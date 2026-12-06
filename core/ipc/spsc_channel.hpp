#pragma once

#include "channel.hpp"

#include <memory>
#include <new>

// SPSC 专用通道：只支持一个生产者和一个消费者。
// 复用 channel.hpp 的共享内存头部布局，但不启动后台线程，也不扫描订阅者。
class SpscPublisher {
private:
  // m_wpos 和 m_rpos 是生产者侧缓存的位置，分别表示已写入和已释放的位置。
  int m_buffer_size = 0;
  int m_mask = 0;
  uint8_t *p_all_buffer = nullptr;
  uint8_t *p_buffer = nullptr;
  IPCHeadInfo *p_head = nullptr;
  MemoryRegion m_memory;
  uint64_t m_wpos = 0;
  uint64_t m_rpos = 0;
  bool m_created = false;

  SubscribeItem *subscriber_item() const {
    // SPSC 固定使用第一个订阅槽位，不需要遍历 MAX_SUBSCRIBE_NUM。
    return p_head == nullptr ? nullptr : &p_head->sub_item[0];
  }

public:
  ~SpscPublisher() = default;

  int create(int buffer_size, const std::string &topic_name,
             const MemoryType &type) {
    // 环形缓冲区大小必须是 2 的幂，便于使用 mask 计算偏移。
    if (buffer_size <= 0 || (buffer_size & (buffer_size - 1)) != 0 ||
        buffer_size > static_cast<int>(std::numeric_limits<int>::max() -
                                       sizeof(IPCHeadInfo)) ||
        m_created) {
      return channel_status::kInvalidArgument;
    }

    // metadata 和 data 分开映射；两者仍由同一个 MemoryRegion 管理。
    int result = type == MemoryType::Thread
                     ? m_memory.create_thread_split(
                           static_cast<size_t>(buffer_size),
                           sizeof(IPCHeadInfo))
                 : type == MemoryType::Shared
                     ? m_memory.create_shared_split(topic_name,
                                                    static_cast<size_t>(buffer_size))
                     : channel_status::kInvalidArgument;
    if (result != channel_status::kOk)
      return result;

    p_all_buffer = static_cast<uint8_t *>(m_memory.metadata());
    p_head = reinterpret_cast<IPCHeadInfo *>(p_all_buffer);
    p_buffer = static_cast<uint8_t *>(m_memory.data());

    channel_atomic::store(&p_head->pub_pos, uint64_t{0});
    channel_atomic::store(&p_head->active_sub_num, uint64_t{0});
    channel_atomic::store(&p_head->curr_ts, get_ns_monotonic());
    p_head->buffer_size = static_cast<uint64_t>(buffer_size);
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

    // 初始化完整订阅槽位，保持共享内存头部格式与 channel.hpp 一致。
    for (auto &item : p_head->sub_item) {
      channel_atomic::store(&item.sub_pos, uint64_t{0}, __ATOMIC_RELAXED);
      channel_atomic::store(&item.curr_ts, uint64_t{0}, __ATOMIC_RELAXED);
      channel_atomic::store(&item.is_active, uint8_t{0}, __ATOMIC_RELAXED);
      item.reverse[0] = '\0';
    }
    __atomic_store_n(&p_head->init_state, uint32_t{1}, __ATOMIC_RELEASE);

    m_buffer_size = buffer_size;
    m_mask = buffer_size - 1;
    m_wpos = 0;
    m_rpos = 0;
    m_created = true;
    return channel_status::kOk;
  }

  int try_push(const char *data, int len) {
    if (!m_created || data == nullptr || len < 1 || len > m_buffer_size) {
      return channel_status::kInvalidArgument;
    }

    SubscribeItem *item = subscriber_item();
    if (item == nullptr)
      return channel_status::kNoSubscriber;

    // 先使用生产者本地缓存；空间不足时再从消费者同步 sub_pos。
    uint64_t available = m_buffer_size - (m_wpos - m_rpos);
    if (available < static_cast<uint64_t>(len)) {
      m_rpos = channel_atomic::load(&item->sub_pos);
      available = m_buffer_size - (m_wpos - m_rpos);
      if (available < static_cast<uint64_t>(len)) {
        return channel_status::kWouldBlock;
      }
    }

    // 数据可能跨越环形缓冲区尾部，因此需要拆成两次 memcpy。
    int offset = static_cast<int>(m_wpos & static_cast<uint64_t>(m_mask));
    int right_available = m_buffer_size - offset;
    if (right_available >= len) {
      ::memcpy(p_buffer + offset, data, len);
    } else {
      ::memcpy(p_buffer + offset, data, right_available);
      ::memcpy(p_buffer, data + right_available, len - right_available);
    }

    m_wpos += static_cast<uint64_t>(len);
    channel_atomic::store(&p_head->pub_pos, m_wpos);
    channel_atomic::store(&p_head->curr_ts, get_ns_monotonic());
    return channel_status::kOk;
  }

  SharedMemoryView shared_memory() const { return m_memory.view(); }
  size_t shared_memory_size() const {
    return sizeof(IPCHeadInfo) + static_cast<size_t>(m_buffer_size);
  }

  // 释放当前通道，允许同一个对象再次 create()。
  int close() {
    m_memory = MemoryRegion{};
    p_all_buffer = nullptr;
    p_buffer = nullptr;
    p_head = nullptr;
    m_buffer_size = 0;
    m_mask = 0;
    m_wpos = 0;
    m_rpos = 0;
    m_created = false;
    return channel_status::kOk;
  }
};

class SpscSubscriber {
private:
  // 消费者独占 m_rpos；m_wpos 只在本地缓存后从共享头部刷新。
  int m_buffer_size = 0;
  int m_mask = 0;
  uint8_t *p_all_buffer = nullptr;
  uint8_t *p_buffer = nullptr;
  IPCHeadInfo *p_head = nullptr;
  SubscribeItem *item = nullptr;
  MemoryRegion m_memory;
  uint64_t m_wpos = 0;
  uint64_t m_rpos = 0;
  std::unique_ptr<char[]> m_single_max_buffer;
  int m_single_max_size = 0;
  int m_last_read_size_lock = 0;

  int attach(const SharedMemoryView &view) {
    if (view.metadata == nullptr || view.data == nullptr || item != nullptr) {
      return channel_status::kInvalidArgument;
    }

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
      reset();
      return channel_status::kInvalidArgument;
    }

    // SPSC 不计算 is_active，调用方负责保证只有一个消费者连接。
    SubscribeItem *candidate = &p_head->sub_item[0];
    p_buffer = static_cast<uint8_t *>(view.data);
    m_buffer_size = static_cast<int>(p_head->buffer_size);
    m_mask = m_buffer_size - 1;
    m_rpos = channel_atomic::load(&p_head->pub_pos);
    m_wpos = m_rpos;
    channel_atomic::store(&candidate->sub_pos, m_rpos, __ATOMIC_RELAXED);
    channel_atomic::store(&candidate->curr_ts, get_ns_monotonic(),
                          __ATOMIC_RELAXED);
    item = candidate;
    return channel_status::kOk;
  }

  void reset() {
    p_all_buffer = nullptr;
    p_buffer = nullptr;
    p_head = nullptr;
    item = nullptr;
    m_buffer_size = 0;
    m_mask = 0;
    m_wpos = 0;
    m_rpos = 0;
    m_last_read_size_lock = 0;
  }

public:
  ~SpscSubscriber() { unsubscribe(); }

  int subscribe(const std::string &topic_name) {
    int result = m_memory.open_shared_split(topic_name);
    if (result != 0)
      return result;
    result = attach(m_memory.view());
    if (result != 0)
      m_memory = MemoryRegion{};
    return result;
  }

  int subscribe(const SharedMemoryView &view) { return attach(view); }

  int unsubscribe() {
    if (m_single_max_buffer) {
      m_single_max_buffer.reset();
      m_single_max_size = 0;
    }
    reset();
    // Shared 模式的订阅由 m_memory 持有 mmap/fd；退订后必须释放它，
    // 否则同一个对象无法再次 open_shared。
    m_memory = MemoryRegion{};
    return channel_status::kOk;
  }

  int enable_pop_lock_mode(int single_max_block_size) {
    if (single_max_block_size > m_buffer_size || single_max_block_size < 1) {
      return channel_status::kInvalidArgument;
    }
    if (m_single_max_buffer == nullptr) {
      std::unique_ptr<char[]> buffer(
          new (std::nothrow) char[single_max_block_size]);
      if (buffer == nullptr) {
        return channel_status::kNoMemory;
      }
      m_single_max_size = single_max_block_size;
      m_single_max_buffer = std::move(buffer);
      return channel_status::kOk;
    }
    return channel_status::kInvalidArgument;
  }

  const char *try_pop_lock(int len) {
    if (m_single_max_buffer == nullptr || len > m_single_max_size) {
      return nullptr;
    }

    if (len < 1 || len > m_buffer_size || item == nullptr) {
      return nullptr;
    }

    // 未释放锁
    if (m_last_read_size_lock > 0) {
      return nullptr;
    }

    // curr_ts 仅保留 mem head 的兼容字段；SPSC 不用它判断消费者状态。
    channel_atomic::store(&item->curr_ts, get_ns_monotonic());
    // 没有可读数据时刷新生产者位置，避免每次都访问共享内存。
    uint64_t available = m_wpos - m_rpos;
    if (available < static_cast<uint64_t>(len)) {
      m_wpos = channel_atomic::load(&p_head->pub_pos);
      available = m_wpos - m_rpos;
      if (available < static_cast<uint64_t>(len))
        return nullptr;
    }

    // 数据可能跨越环形缓冲区尾部，需要拆分读取。
    int offset = static_cast<int>(m_rpos & static_cast<uint64_t>(m_mask));
    int right_available = m_buffer_size - offset;
    m_last_read_size_lock = len;
    if (right_available >= len) {
      return (char *)(p_buffer + offset);
    } else {
      ::memcpy(m_single_max_buffer.get(), p_buffer + offset, right_available);
      ::memcpy(m_single_max_buffer.get() + right_available, p_buffer,
               len - right_available);
      return m_single_max_buffer.get();
    }
    return nullptr;
  }

  int pop_unlock() {
    if (m_last_read_size_lock < 1 || !item) {
      return channel_status::kInvalidArgument;
    }
    // 先完成本地消费，再发布新的 sub_pos 给生产者。
    m_rpos += static_cast<uint64_t>(m_last_read_size_lock);
    channel_atomic::store(&item->sub_pos, m_rpos);
    m_last_read_size_lock = 0;
    return channel_status::kOk;
  }

  int try_pop(char *data, int len) {
    // lock 模式读取，不能混用，未释放锁
    if (m_last_read_size_lock > 0) {
      return channel_status::kInvalidArgument;
    }

    if (data == nullptr || len < 1 || len > m_buffer_size || item == nullptr) {
      return channel_status::kInvalidArgument;
    }

    // curr_ts 仅保留 mem head 的兼容字段；SPSC 不用它判断消费者状态。
    channel_atomic::store(&item->curr_ts, get_ns_monotonic());
    // 没有可读数据时刷新生产者位置，避免每次都访问共享内存。
    uint64_t available = m_wpos - m_rpos;
    if (available < static_cast<uint64_t>(len)) {
      m_wpos = channel_atomic::load(&p_head->pub_pos);
      available = m_wpos - m_rpos;
      if (available < static_cast<uint64_t>(len)) {
        return channel_status::kWouldBlock;
      }
    }

    // 数据可能跨越环形缓冲区尾部，需要拆分读取。
    int offset = static_cast<int>(m_rpos & static_cast<uint64_t>(m_mask));
    int right_available = m_buffer_size - offset;
    if (right_available >= len) {
      ::memcpy(data, p_buffer + offset, len);
    } else {
      ::memcpy(data, p_buffer + offset, right_available);
      ::memcpy(data + right_available, p_buffer, len - right_available);
    }

    // 先完成本地消费，再发布新的 sub_pos 给生产者。
    m_rpos += static_cast<uint64_t>(len);
    channel_atomic::store(&item->sub_pos, m_rpos);
    return channel_status::kOk;
  }
};
