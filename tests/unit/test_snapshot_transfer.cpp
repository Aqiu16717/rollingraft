#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <thread>

#include "rollingraft/raft_node.h"

#include "mock/mock_persister.h"
#include "mock/mock_state_machine.h"
#include "test_port.h"
#include <gtest/gtest.h>

using namespace rollingraft;

namespace {
class UnreadableStatePersister : public MockPersister {
 public:
  explicit UnreadableStatePersister(std::shared_ptr<int> closes) : closes_(std::move(closes)) {}
  Status LoadState(PersistentState&) override {
    return Status::Corruption("injected persistent state read failure");
  }
  void Close() override {
    ++*closes_;
    MockPersister::Close();
  }

 private:
  std::shared_ptr<int> closes_;
};

class UnreadableLogPersister : public MockPersister {
 public:
  UnreadableLogPersister(std::shared_ptr<int> closes, std::shared_ptr<bool> readable)
      : closes_(std::move(closes)), readable_(std::move(readable)) {}
  Status GetEntries(uint64_t start, uint64_t end, std::vector<RaftLogEntry>* out) override {
    if (!*readable_) {
      return Status::Corruption("injected log read failure");
    }
    return MockPersister::GetEntries(start, end, out);
  }
  void Close() override {
    ++*closes_;
    MockPersister::Close();
  }

 private:
  std::shared_ptr<int> closes_;
  std::shared_ptr<bool> readable_;
};

class SnapshotReadRetryPersister : public MockPersister {
 public:
  SnapshotReadRetryPersister(std::shared_ptr<int> closes, std::shared_ptr<bool> readable)
      : closes_(std::move(closes)), readable_(std::move(readable)) {}

  bool HasSnapshot() const override { return true; }
  Status LoadSnapshotStream(const std::function<void(const std::string&)>& on_chunk,
                            uint64_t& last_index, uint64_t& last_term) override {
    if (!*readable_) {
      on_chunk("4:partial\n");
      return Status::Error("injected snapshot read failure");
    }
    on_chunk("4:previous\n5:");
    on_chunk("restored\n");
    last_index = 5;
    last_term = 1;
    return Status::OK();
  }
  void Close() override {
    ++*closes_;
    MockPersister::Close();
  }

 private:
  std::shared_ptr<int> closes_;
  std::shared_ptr<bool> readable_;
};

class RejectSnapshotStateMachine : public MockStateMachine {
 public:
  bool Restore(const std::vector<uint8_t>&) override { return false; }
};
}  // namespace

/**
 * Snapshot transfer tests.
 *
 * These tests verify snapshot creation, restore, and metadata handling.
 */

class SnapshotTransferTest : public ::testing::Test {
 protected:
  void SetUp() override {
    sm_ = std::make_shared<MockStateMachine>();
    ports_ = GetTestPorts(10);
  }

  void TearDown() override {
    if (node_) {
      node_->Stop();
    }
  }

  RaftNodeConfig MakeConfig(NodeId id, const std::vector<NodeId>& peers) {
    RaftNodeConfig config;
    config.node_id = id;
    config.listen_addr = "127.0.0.1:" + std::to_string(ports_[id]);
    config.election_timeout_ms = 300;
    config.heartbeat_interval_ms = 100;
    config.data_dir = "/tmp/raft_test_node_" + std::to_string(id);

    for (NodeId peer_id : peers) {
      config.peers.push_back("127.0.0.1:" + std::to_string(ports_[peer_id]));
      config.peer_node_ids.push_back(peer_id);
    }

    return config;
  }

  std::shared_ptr<MockStateMachine> sm_;
  std::unique_ptr<RaftNode> node_;
  std::vector<uint16_t> ports_;
};

TEST_F(SnapshotTransferTest, StateMachine_CreateSnapshotCalled) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  EXPECT_TRUE(node_->Start().ok());

  // CreateSnapshot is called during normal operation
  // when snapshot threshold is reached
  auto snapshot = sm_->CreateSnapshot();
  EXPECT_NE(snapshot, nullptr);
}

TEST_F(SnapshotTransferTest, Start_UnreadablePersistentState_ClosesAndReturnsError) {
  auto closes = std::make_shared<int>(0);
  auto config = MakeConfig(1, {2, 3});
  config.persister_factory = [closes] {
    return std::make_unique<UnreadableStatePersister>(closes);
  };
  node_ = std::make_unique<RaftNode>(config, sm_);
  for (int attempt = 1; attempt <= 2; ++attempt) {
    auto status = node_->Start();
    EXPECT_TRUE(status.IsCorruption()) << status.ToString();
    EXPECT_EQ(*closes, attempt);
    EXPECT_TRUE(sm_->GetAppliedCommands().empty());
  }
}

TEST_F(SnapshotTransferTest, Start_UnreadableLog_ClosesAndCanRetry) {
  auto closes = std::make_shared<int>(0);
  auto readable = std::make_shared<bool>(false);
  auto config = MakeConfig(1, {2, 3});
  config.persister_factory = [closes, readable] {
    auto persister = std::make_unique<UnreadableLogPersister>(closes, readable);
    EXPECT_TRUE(persister->AppendEntries({RaftLogEntry(1, 1, "persisted")}).ok());
    return persister;
  };
  node_ = std::make_unique<RaftNode>(config, sm_);
  for (int attempt = 1; attempt <= 2; ++attempt) {
    auto status = node_->Start();
    EXPECT_TRUE(status.IsCorruption()) << status.ToString();
    EXPECT_EQ(*closes, attempt);
    EXPECT_TRUE(sm_->GetAppliedCommands().empty());
  }

  *readable = true;
  const auto status = node_->Start();
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(*closes, 2);
  EXPECT_TRUE(sm_->GetAppliedCommands().empty());
}

TEST_F(SnapshotTransferTest, Start_PartialSnapshotRead_ClosesAndCanRetry) {
  class RecordingStateMachine : public MockStateMachine {
   public:
    ApplyResult Apply(std::span<const uint8_t> data, uint64_t index) override {
      {
        std::lock_guard lock(recording_mutex_);
        applied_indices_.push_back(index);
      }
      return MockStateMachine::Apply(data, index);
    }

    std::vector<uint64_t> AppliedIndices() const {
      std::lock_guard lock(recording_mutex_);
      return applied_indices_;
    }

   private:
    mutable std::mutex recording_mutex_;
    std::vector<uint64_t> applied_indices_;
  };

  auto recording_sm = std::make_shared<RecordingStateMachine>();
  sm_ = recording_sm;
  auto closes = std::make_shared<int>(0);
  auto readable = std::make_shared<bool>(false);
  auto config = MakeConfig(1, {});
  config.election_timeout_ms = 50;
  config.heartbeat_interval_ms = 20;
  config.data_dir = std::filesystem::temp_directory_path().string();
  config.persister_factory = [closes, readable] {
    auto persister = std::make_unique<SnapshotReadRetryPersister>(closes, readable);
    EXPECT_TRUE(persister->SaveState({1, -1}).ok());
    // The persisted prefix can still be present if compaction has not removed it.
    RaftLogEntry covered;
    covered.index_ = 5;
    covered.term_ = 1;
    covered.data_ = "restored";
    RaftLogEntry suffix;
    suffix.index_ = 6;
    suffix.term_ = 1;
    suffix.data_ = "persisted_tail";
    EXPECT_TRUE(persister->AppendEntries({covered, suffix}).ok());
    return persister;
  };
  node_ = std::make_unique<RaftNode>(config, sm_);

  for (int attempt = 1; attempt <= 2; ++attempt) {
    const auto status = node_->Start();
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.GetMessage().find("injected snapshot read failure"), std::string::npos);
    EXPECT_EQ(*closes, attempt);
    EXPECT_TRUE(sm_->GetAppliedCommands().empty());
    EXPECT_EQ(sm_->GetLastAppliedIndex(), 0);
  }

  *readable = true;
  const auto status = node_->Start();
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(*closes, 2);
  EXPECT_EQ(sm_->GetAppliedCommands(), (std::vector<std::string>{"previous", "restored"}));
  EXPECT_EQ(sm_->GetLastAppliedIndex(), 5);

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!node_->IsLeader() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_TRUE(node_->IsLeader());

  auto applied = std::make_shared<std::promise<ApplyResult>>();
  auto result = applied->get_future();
  const auto proposal = node_->Propose(
      "new_command", [applied](const ApplyResult& value) { applied->set_value(value); });
  ASSERT_TRUE(proposal.ok()) << proposal.ToString();
  ASSERT_EQ(result.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  const auto applied_result = result.get();
  EXPECT_TRUE(applied_result.success) << applied_result.error_message;
  EXPECT_EQ(applied_result.applied_index, 7);
  EXPECT_EQ(recording_sm->AppliedIndices(), (std::vector<uint64_t>{6, 7}));
  EXPECT_EQ(sm_->GetAppliedCommands(),
            (std::vector<std::string>{"previous", "restored", "persisted_tail", "new_command"}));
}

TEST_F(SnapshotTransferTest, Start_RejectedSnapshot_ReturnsError) {
  auto config = MakeConfig(1, {2, 3});
  config.persister_factory = [] {
    auto persister = std::make_unique<MockPersister>();
    persister->SaveSnapshot("5:restored\n", 5, 1);
    return persister;
  };
  node_ = std::make_unique<RaftNode>(config, std::make_shared<RejectSnapshotStateMachine>());
  auto status = node_->Start();
  EXPECT_FALSE(status.ok());
  EXPECT_NE(status.GetMessage().find("snapshot"), std::string::npos);
}

TEST_F(SnapshotTransferTest, StateMachine_SnapshotMetadata) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  EXPECT_TRUE(node_->Start().ok());

  auto snapshot = sm_->CreateSnapshot();
  const auto& meta = snapshot->GetMeta();

  // Verify metadata fields exist
  EXPECT_GE(meta.last_included_index_, 0);
  EXPECT_GE(meta.last_included_term_, 0);
}

TEST_F(SnapshotTransferTest, StateMachine_RestoreFromSnapshot) {
  auto config = MakeConfig(1, {2, 3});

  // Create some state in state machine
  sm_->Apply(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>("cmd1"), 4), 1);
  sm_->Apply(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>("cmd2"), 4), 2);

  // Create snapshot
  auto snapshot = sm_->CreateSnapshot();

  // Reset state machine
  sm_->Reset();
  EXPECT_EQ(sm_->GetLastAppliedIndex(), 0);

  // Restore from snapshot
  std::vector<uint8_t> snapshot_data;
  snapshot_data.resize(100);  // Mock snapshot data
  EXPECT_TRUE(sm_->Restore(snapshot_data));
}

TEST_F(SnapshotTransferTest, Persister_SnapshotSaveAndLoad) {
  auto persister = std::make_unique<MockPersister>();
  persister->Open("/tmp/test");

  // Save snapshot
  std::string snapshot_data = "test_snapshot_data";
  auto status = persister->SaveSnapshot(snapshot_data, 100, 5);
  EXPECT_TRUE(status.ok());

  // Load snapshot
  std::string loaded_data;
  uint64_t last_index, last_term;
  status = persister->LoadSnapshot(loaded_data, last_index, last_term);
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(last_index, 100);
  EXPECT_EQ(last_term, 5);
}

TEST_F(SnapshotTransferTest, Persister_HasSnapshot) {
  auto persister = std::make_unique<MockPersister>();
  persister->Open("/tmp/test");

  EXPECT_FALSE(persister->HasSnapshot());

  // Save snapshot
  persister->SaveSnapshot("data", 1, 1);

  EXPECT_TRUE(persister->HasSnapshot());
}

TEST_F(SnapshotTransferTest, StateMachine_TriggerWaiters) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  EXPECT_TRUE(node_->Start().ok());

  std::atomic<bool> waiter_called{false};
  sm_->WaitIndex(5, [&]() { waiter_called = true; });

  // Initially not called
  EXPECT_FALSE(waiter_called);

  // Notify waiters up to index 5
  sm_->NotifyWaiters(5);

  // Waiter should be called
  EXPECT_TRUE(waiter_called);
}

TEST_F(SnapshotTransferTest, StateMachine_WaiterNotCalledIfIndexNotReached) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  EXPECT_TRUE(node_->Start().ok());

  std::atomic<bool> waiter_called{false};
  sm_->WaitIndex(10, [&]() { waiter_called = true; });

  // Notify waiters up to index 5 (less than 10)
  sm_->NotifyWaiters(5);

  // Waiter should not be called
  EXPECT_FALSE(waiter_called);
}

// Note: Full snapshot transfer testing requires:
// 1. Leader triggering snapshot on follower
// 2. InstallSnapshot RPC
// 3. State machine restoration during runtime
// These require more complex test setup.
// See integration tests for complete snapshot testing.
