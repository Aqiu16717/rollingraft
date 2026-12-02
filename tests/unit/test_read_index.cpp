#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <thread>

#include "rollingraft/raft_node.h"

#include "mock/mock_persister.h"
#include "mock/mock_state_machine.h"
#include "test_port.h"
#include <gtest/gtest.h>

using namespace rollingraft;

/**
 * ReadIndex tests for linearizable read.
 */

class ReadIndexTest : public ::testing::Test {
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

TEST_F(ReadIndexTest, Follower_RejectReadIndex) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  EXPECT_TRUE(node_->Start().ok());

  // As follower, ReadIndex should fail
  std::atomic<bool> callback_called{false};
  auto status = node_->ReadIndex([&]() { callback_called = true; });

  EXPECT_FALSE(status.ok());
  EXPECT_FALSE(callback_called);
}

TEST_F(ReadIndexTest, ReadIndex_BeforeStart_ReturnsError) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);

  auto status = node_->ReadIndex([]() {});
  EXPECT_FALSE(status.ok());
}

TEST_F(ReadIndexTest, ReadIndex_ReturnsNotLeader) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  EXPECT_TRUE(node_->Start().ok());

  auto status = node_->ReadIndex([]() {});
  EXPECT_FALSE(status.ok());
  // Should indicate not leader
  EXPECT_NE(status.ToString().find("leader"), std::string::npos) << status.ToString();
}

TEST_F(ReadIndexTest, Leader_WaitsForCommittedEntryToApply) {
  class BlockingStateMachine : public MockStateMachine {
   public:
    explicit BlockingStateMachine(std::shared_future<void> release)
        : release_(std::move(release)) {}

    ApplyResult Apply(std::span<const uint8_t> data, uint64_t index) override {
      apply_started.set_value(index);
      if (release_.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        ApplyResult failed;
        failed.error_message = "Timed out waiting to release test apply";
        return failed;
      }
      return MockStateMachine::Apply(data, index);
    }

    std::promise<uint64_t> apply_started;

   private:
    std::shared_future<void> release_;
  };

  std::promise<void> release_apply;
  auto state_machine = std::make_shared<BlockingStateMachine>(release_apply.get_future().share());
  auto apply_started = state_machine->apply_started.get_future();
  auto config = MakeConfig(1, {});
  config.election_timeout_ms = 50;
  config.heartbeat_interval_ms = 20;
  config.leader_lease_enabled = false;
  config.data_dir = std::filesystem::temp_directory_path().string();
  config.persister_factory = [] { return std::make_unique<MockPersister>(); };
  node_ = std::make_unique<RaftNode>(config, state_machine);
  ASSERT_TRUE(node_->Start().ok());

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!node_->IsLeader() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_TRUE(node_->IsLeader());

  const auto proposal = node_->Propose("visible_after_apply", [](const ApplyResult&) {});
  ASSERT_TRUE(proposal.ok()) << proposal.ToString();
  ASSERT_EQ(apply_started.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  const auto committed_index = apply_started.get();
  ASSERT_EQ(node_->GetCommitIndex(), committed_index);
  EXPECT_TRUE(state_machine->GetAppliedCommands().empty());

  auto read = std::make_shared<std::promise<std::vector<std::string>>>();
  auto result = read->get_future();
  const auto status = node_->ReadIndex(
      [read, state_machine] { read->set_value(state_machine->GetAppliedCommands()); });
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(result.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);

  release_apply.set_value();
  ASSERT_EQ(result.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(result.get(), std::vector<std::string>{"visible_after_apply"});
}
