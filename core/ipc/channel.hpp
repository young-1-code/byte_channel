#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <thread>

#include "channel_comm.h"
#include "mem_region.hpp"

#define MAGIC_HEAD_NUM 0xFEEFF55FE55F
#define CACHE_LINE_SIZE 64
#define MAX_SUBSCRIBE_NUM 32
#define TIME_OUT (10ULL * 1000 * 1000 * 1000) // 10S
#define IPC_HEAD_VERSION 1U

#define likely()
#define unlikely()

struct SubscribeItem {
  uint64_t sub_pos;
  uint64_t curr_ts;  // 计算是否 active，超过 10 秒判断消费者关闭
  uint8_t is_active; // 0=free, 1=registering, 2=active
  char reverse[47];  //订阅topic名字
};

struct alignas(CACHE_LINE_SIZE) IPCHeadInfo {
  uint64_t magic_num; //魔幻数
  uint32_t version;
  uint32_t header_size;
  uint64_t buffer_size; //存放数据的缓冲区大小
  uint64_t data_offset;
  uint64_t data_size;
  uint64_t mapped_size;
  uint32_t page_mode;
  uint32_t page_size;
  uint32_t init_state;
  uint32_t metadata_checksum;
  uint64_t curr_ts; //计算是否 active，超过 10 秒判断 producer 关闭
  char topic_name[48];                              //订阅topic名字
  alignas(CACHE_LINE_SIZE) uint64_t active_sub_num; //活跃的订阅者数量
  alignas(CACHE_LINE_SIZE) uint64_t pub_pos; //最慢订阅者消费的位置
  SubscribeItem sub_item[MAX_SUBSCRIBE_NUM];
};

class Publisher {
private:
  alignas(
      CACHE_LINE_SIZE) std::atomic<uint64_t> min_sub_pos; //最慢订阅者消费的位置
  int m_buffer_size;
  int m_mask;
  uint8_t *p_all_buffer;
  uint8_t *p_buffer;
  IPCHeadInfo *p_head;
  MemoryRegion m_memory;
  std::thread _th;
  uint64_t m_wpos, m_rpos;
  std::atomic<bool> m_stop{false};
  bool m_created = false;

public:
  Publisher()
      : m_buffer_size(0), m_mask(0), p_all_buffer(nullptr), p_buffer(nullptr),
        p_head(nullptr), m_wpos(0), m_rpos(0) {}

  ~Publisher() {
    m_stop.store(true, std::memory_order_release);
    if (_th.joinable())
      _th.join();
  }

  // 线程间通信
  int create(int buffer_size, const std::string &topic_name,
             const MemoryType &type) {
    // 1.判断是否是2的此幂
    if (buffer_size <= 0 || (buffer_size & (buffer_size - 1)) != 0 ||
        buffer_size > static_cast<int>(std::numeric_limits<int>::max() -
                                       sizeof(IPCHeadInfo))) {
      return channel_status::kInvalidArgument;
    }
    if (m_created)
      return channel_status::kInvalidArgument;

    if (type == MemoryType::Thread) {
      int result = m_memory.create_thread_split(
          static_cast<size_t>(buffer_size), sizeof(IPCHeadInfo));
      if (result != channel_status::kOk)
        return result;
    } else if (type == MemoryType::Shared) {
      int result = m_memory.create_shared_split(
          topic_name, static_cast<size_t>(buffer_size));
      if (result != channel_status::kOk)
        return result;
    } else {
      // 非法参数
      return channel_status::kInvalidArgument;
    }
    p_all_buffer = static_cast<uint8_t *>(m_memory.metadata());

    p_head = (IPCHeadInfo *)p_all_buffer;
    channel_atomic::store(&p_head->pub_pos, uint64_t{0});
    channel_atomic::store(&p_head->active_sub_num, uint64_t{0});
    channel_atomic::store(&p_head->curr_ts, get_ns_monotonic());
    p_head->buffer_size = buffer_size;
    p_head->data_offset = 0;
    p_head->data_size = static_cast<uint64_t>(buffer_size);
    p_head->mapped_size = static_cast<uint64_t>(m_memory.data_size());
    p_head->page_mode = 0;
    p_head->page_size = 4096;
    p_head->magic_num = MAGIC_HEAD_NUM;
    p_head->version = IPC_HEAD_VERSION;
    p_head->header_size = sizeof(IPCHeadInfo);
    ::strncpy(p_head->topic_name, topic_name.c_str(),
              sizeof(p_head->topic_name));
    p_head->topic_name[sizeof(p_head->topic_name) - 1] = '\0';
    for (auto &item : p_head->sub_item) {
      channel_atomic::store(&item.sub_pos, uint64_t{0}, __ATOMIC_RELAXED);
      channel_atomic::store(&item.curr_ts, uint64_t{0}, __ATOMIC_RELAXED);
      channel_atomic::store(&item.is_active, uint8_t{0}, __ATOMIC_RELAXED);
      item.reverse[0] = '\0';
    }
    __atomic_store_n(&p_head->init_state, uint32_t{1}, __ATOMIC_RELEASE);

    //对象中变量
    min_sub_pos.store(0, std::memory_order_release);
    m_buffer_size = buffer_size;
    m_mask = buffer_size - 1;
    m_wpos = 0;
    m_rpos = 0;
    p_buffer = static_cast<uint8_t *>(m_memory.data());
    m_created = true;

    _th = std::thread([this]() {
      int buffer_size = p_head->buffer_size;
      int mask = buffer_size - 1;
      uint64_t wpos = 0;
      uint64_t last_wpos = 0;
      uint64_t last_min_pos = 0;
      while (!m_stop.load(std::memory_order_acquire)) {
        uint64_t min_pos = 0;
        bool has_active_subscriber = false;
        uint64_t rpos = 0;

        for (int i = 0; i < MAX_SUBSCRIBE_NUM; ++i) {
          auto &item = p_head->sub_item[i];

          if (channel_atomic::load(&item.is_active) != 2)
            continue;

          rpos = channel_atomic::load(&item.sub_pos);
          wpos = channel_atomic::load(&p_head->pub_pos);

          // 判断是否阻塞生产，判活
          if ((wpos - rpos) > static_cast<uint64_t>(mask)) {
            uint64_t last_seen = channel_atomic::load(&item.curr_ts);
            uint64_t now = get_ns_monotonic();
            if (now - last_seen > TIME_OUT &&
                last_seen == channel_atomic::load(&item.curr_ts)) {
              uint8_t expected = 2;
              if (channel_atomic::compare_exchange(&item.is_active, &expected,
                                                   uint8_t{0})) {
                channel_atomic::fetch_sub(&p_head->active_sub_num, uint64_t{1});
              }
              continue;
            }
          }

          if (!has_active_subscriber) {
            min_pos = rpos;
            has_active_subscriber = true;
          } else {
            min_pos = std::min<uint64_t>(min_pos, rpos);
          }
        }

        if (!has_active_subscriber) {
          min_pos = channel_atomic::load(&p_head->pub_pos);
        }
        this->min_sub_pos.store(min_pos, std::memory_order_release);

        // 读写频率不高时候休眠，降低 CPU 负载；有数据推进时保持自旋，
        // 以便尽快更新最慢订阅者位置。
        wpos = channel_atomic::load(&p_head->pub_pos);
        const bool progressed = wpos != last_wpos || min_pos != last_min_pos;
        if (!has_active_subscriber) {
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        } else if (!progressed) {
          std::this_thread::sleep_for(std::chrono::microseconds(50));
        } else if ((wpos - min_pos) * 3 > static_cast<uint64_t>(mask)) {
          std::this_thread::sleep_for(std::chrono::nanoseconds(1));
        }
        last_wpos = wpos;
        last_min_pos = min_pos;
      }
    });
    return channel_status::kOk;
  }

  int try_push(const char *p_data, int len) {
    if (!m_created || p_head == nullptr) {
      return channel_status::kNotInitialized;
    }

    // 参数校验
    if (len > m_buffer_size || p_data == nullptr || len < 1) {
      return channel_status::kInvalidArgument;
    }
    // 最慢订阅者的可读空间长度
    uint64_t avialbe_wlen = m_wpos - m_rpos;
    if (avialbe_wlen > static_cast<uint64_t>(m_buffer_size)) {
      // 系统错误
      return channel_status::kSystemError;
    }
    // 可写空间长度
    avialbe_wlen = m_buffer_size - avialbe_wlen;
    if (avialbe_wlen < static_cast<uint64_t>(len)) {
      //刷新数据
      m_wpos = channel_atomic::load(&p_head->pub_pos);
      m_rpos = min_sub_pos.load(std::memory_order_acquire);
      //再次计算
      avialbe_wlen = m_wpos - m_rpos;
      if (avialbe_wlen > static_cast<uint64_t>(m_buffer_size)) {
        // 系统错误
        return channel_status::kSystemError;
      }
      avialbe_wlen = m_buffer_size - avialbe_wlen;
      // 再次判断
      if (avialbe_wlen < static_cast<uint64_t>(len)) {
        // 可写入空间不足
        return channel_status::kWouldBlock;
      }
    }

    int wpos = (m_wpos & m_mask);

    int right_avb_len = m_buffer_size - wpos;

    if (right_avb_len >= len) {
      ::memcpy(p_buffer + wpos, p_data, len);
    } else {
      ::memcpy(p_buffer + wpos, p_data, right_avb_len);
      ::memcpy(p_buffer, p_data + right_avb_len, len - right_avb_len);
    }

    channel_atomic::fetch_add(&p_head->pub_pos, static_cast<uint64_t>(len));
    channel_atomic::store(&p_head->curr_ts, get_ns_monotonic());
    m_wpos += len;

    return channel_status::kOk;
  }

  int get_available_publish_len() const {
    // 该接口返回可写字节数而不是状态码；未初始化时按无可用空间处理，
    // 同时避免解引用空的共享内存头部。
    if (!m_created || p_head == nullptr) {
      return 0;
    }
    uint64_t pub_pos = channel_atomic::load(&p_head->pub_pos);
    uint64_t min_pos = min_sub_pos.load(std::memory_order_acquire);
    uint64_t occupied = pub_pos - min_pos;
    if (occupied > static_cast<uint64_t>(m_buffer_size))
      return 0;
    return static_cast<int>(m_buffer_size - occupied);
  }

  SharedMemoryView shared_memory() const { return m_memory.view(); }
  size_t shared_memory_size() const {
    return m_memory.data_size();
  }
};

class Subscriber {
private:
  int m_buffer_size;
  int m_mask;
  uint8_t *p_all_buffer;
  uint8_t *p_buffer;
  IPCHeadInfo *p_head;
  SubscribeItem *item;
  uint64_t m_wpos, m_rpos;
  MemoryRegion m_memory;
  std::unique_ptr<char[]> m_single_max_buffer;
  int m_single_max_size;
  int m_last_read_size_lock;

public:
  Subscriber()
      : m_buffer_size(0), m_mask(0), p_all_buffer(nullptr), p_buffer(nullptr),
        p_head(nullptr), item(nullptr), m_wpos(0), m_rpos(0),
        m_single_max_size(0), m_last_read_size_lock(0) {}

  ~Subscriber() { unsubscribe(); }

  // 进程间订阅，共享内存
  int subscribe(const std::string &topic_name) {
    int result = m_memory.open_shared_split(topic_name);
    if (result != channel_status::kOk)
      return result;
    result = subscribe(m_memory.view());
    if (result != channel_status::kOk) {
      // attach 失败时也要释放已经建立的 mmap，保证对象可以重试订阅。
      m_memory = MemoryRegion{};
    }
    return result;
  }

  // 进程内订阅
  int subscribe(const SharedMemoryView &view) {
    if (item != nullptr)
      return channel_status::kInvalidArgument;
    if (view.metadata == nullptr || view.data == nullptr)
      return channel_status::kInvalidArgument;

    p_all_buffer = static_cast<uint8_t *>(view.metadata);
    p_head = reinterpret_cast<IPCHeadInfo *>(p_all_buffer);
    for (int attempt = 0; attempt < 1000 &&
         __atomic_load_n(&p_head->init_state, __ATOMIC_ACQUIRE) != 1;
         ++attempt)
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    if (p_head->magic_num != MAGIC_HEAD_NUM ||
        p_head->version != IPC_HEAD_VERSION ||
        p_head->header_size != sizeof(IPCHeadInfo) ||
        p_head->init_state != 1 ||
        p_head->buffer_size == 0 ||
        p_head->data_offset != 0 ||
        p_head->data_size != p_head->buffer_size ||
        p_head->mapped_size < p_head->buffer_size ||
        p_head->buffer_size >
            static_cast<uint64_t>(std::numeric_limits<int>::max()) ||
        (p_head->buffer_size & (p_head->buffer_size - 1)) != 0) {
      p_all_buffer = nullptr;
      p_head = nullptr;
      return channel_status::kInvalidArgument;
    }

    p_buffer = static_cast<uint8_t *>(view.data);
    m_buffer_size = static_cast<int>(p_head->buffer_size);
    m_mask = m_buffer_size - 1;
    uint64_t position = channel_atomic::load(&p_head->pub_pos);
    for (auto &candidate : p_head->sub_item) {
      uint8_t expected = 0;
      if (channel_atomic::compare_exchange(&candidate.is_active, &expected,
                                           uint8_t{1})) {
        channel_atomic::store(&candidate.sub_pos, position, __ATOMIC_RELAXED);
        channel_atomic::store(&candidate.curr_ts, get_ns_monotonic(),
                              __ATOMIC_RELAXED);
        channel_atomic::store(&candidate.is_active, uint8_t{2});
        item = &candidate;
        channel_atomic::fetch_add(&p_head->active_sub_num, uint64_t{1});
        break;
      }
    }
    if (item == nullptr) {
      p_all_buffer = nullptr;
      p_buffer = nullptr;
      p_head = nullptr;
      m_buffer_size = 0;
      m_mask = 0;
      return channel_status::kNoSubscriber;
    }
    m_rpos = channel_atomic::load(&item->sub_pos);
    m_wpos = channel_atomic::load(&p_head->pub_pos);
    return channel_status::kOk;
  }

  int unsubscribe() {
    if (item != nullptr) {
      if (channel_atomic::exchange(&item->is_active, uint8_t{0}) == 2) {
        channel_atomic::fetch_sub(&p_head->active_sub_num, uint64_t{1});
      }
    }
    m_single_max_buffer.reset();
    m_single_max_size = 0;
    m_last_read_size_lock = 0;
    item = nullptr;
    p_head = nullptr;
    p_buffer = nullptr;
    p_all_buffer = nullptr;
    m_buffer_size = 0;
    m_mask = 0;
    m_wpos = 0;
    m_rpos = 0;
    // Thread 模式下这里是空对象；Shared 模式下释放 mmap/fd，允许同一
    // Subscriber 对象再次订阅同一个 topic。
    m_memory = MemoryRegion{};
    return channel_status::kOk;
  }

  int enable_pop_lock_mode(int single_max_block_size) {
    if (single_max_block_size < 1 || single_max_block_size > m_buffer_size) {
      return channel_status::kInvalidArgument;
    }
    if (m_single_max_buffer != nullptr) {
      return channel_status::kInvalidArgument;
    }

    std::unique_ptr<char[]> buffer(
        new (std::nothrow) char[single_max_block_size]);
    if (buffer == nullptr)
      return channel_status::kNoMemory;

    m_single_max_size = single_max_block_size;
    m_single_max_buffer = std::move(buffer);
    return channel_status::kOk;
  }

  const char *try_pop_lock(int len) {
    if (m_single_max_buffer == nullptr || len < 1 || len > m_single_max_size ||
        len > m_buffer_size || item == nullptr || p_head == nullptr ||
        channel_atomic::load(&item->is_active) != 2 ||
        m_last_read_size_lock > 0) {
      return nullptr;
    }

    channel_atomic::store(&item->curr_ts, get_ns_monotonic());

    uint64_t available = m_wpos - m_rpos;
    if (available < static_cast<uint64_t>(len)) {
      m_wpos = channel_atomic::load(&p_head->pub_pos);
      m_rpos = channel_atomic::load(&item->sub_pos);
      available = m_wpos - m_rpos;
      if (available < static_cast<uint64_t>(len))
        return nullptr;
    }

    int rpos = static_cast<int>(m_rpos & static_cast<uint64_t>(m_mask));
    int right_available = m_buffer_size - rpos;
    m_last_read_size_lock = len;
    if (right_available >= len) {
      return reinterpret_cast<const char *>(p_buffer + rpos);
    }

    ::memcpy(m_single_max_buffer.get(), p_buffer + rpos, right_available);
    ::memcpy(m_single_max_buffer.get() + right_available, p_buffer,
             len - right_available);
    return m_single_max_buffer.get();
  }

  int pop_unlock() {
    if (m_last_read_size_lock < 1 || item == nullptr || p_head == nullptr ||
        channel_atomic::load(&item->is_active) != 2) {
      return channel_status::kInvalidArgument;
    }

    m_rpos += static_cast<uint64_t>(m_last_read_size_lock);
    channel_atomic::store(&item->sub_pos, m_rpos);
    m_last_read_size_lock = 0;
    return channel_status::kOk;
  }

  int try_pop(char *p_data, int len) {
    if (m_last_read_size_lock > 0) {
      return channel_status::kInvalidArgument;
    }

    // 参数校验
    if (len > m_buffer_size || p_data == nullptr || len < 1) {
      return channel_status::kInvalidArgument;
    }

    if (item == nullptr || p_head == nullptr ||
        channel_atomic::load(&item->is_active) != 2) {
      return channel_status::kSystemError;
    }
    channel_atomic::store(&item->curr_ts, get_ns_monotonic());

    //本地缓存加载计算
    uint64_t avialbe_wlen = m_wpos - m_rpos;
    if (avialbe_wlen < static_cast<uint64_t>(len)) {
      // 远端数据更新计算
      m_wpos = channel_atomic::load(&p_head->pub_pos);
      m_rpos = channel_atomic::load(&item->sub_pos);
      // 再次计算
      avialbe_wlen = m_wpos - m_rpos;
      // 再次校验
      if (avialbe_wlen < static_cast<uint64_t>(len)) {
        // 可写入空间不足
        return channel_status::kWouldBlock;
      }
    }

    int rpos = m_rpos & m_mask;

    int right_avb_len = m_buffer_size - rpos;

    if (right_avb_len >= len) {
      ::memcpy(p_data, p_buffer + rpos, len);
    } else {
      ::memcpy(p_data, p_buffer + rpos, right_avb_len);
      ::memcpy(p_data + right_avb_len, p_buffer, len - right_avb_len);
    }

    channel_atomic::fetch_add(&item->sub_pos, static_cast<uint64_t>(len));
    m_rpos += len;

    return channel_status::kOk;
  }
};
