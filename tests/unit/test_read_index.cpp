#include <array>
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

TEST_F(ReadIndexTest, Leader_ReleasesReadsAtTheirOwnAppliedIndex) {
  class BlockingStateMachine : public MockStateMachine {
   public:
    explicit BlockingStateMachine(std::array<std::shared_future<void>, 2> releases)
        : releases_(std::move(releases)) {}

    ApplyResult Apply(std::span<const uint8_t> data, uint64_t index) override {
      const auto slot = next_apply_++;
      apply_started.at(slot).set_value(index);
      if (releases_.at(slot).wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        ApplyResult failed;
        failed.error_message = "Timed out waiting to release test apply";
        return failed;
      }
      return MockStateMachine::Apply(data, index);
    }

    std::array<std::promise<uint64_t>, 2> apply_started;

   private:
    std::array<std::shared_future<void>, 2> releases_;
    size_t next_apply_ = 0;
  };

  std::promise<void> release_first;
  std::promise<void> release_second;
  auto state_machine = std::make_shared<BlockingStateMachine>(
      std::array{release_first.get_future().share(), release_second.get_future().share()});
  auto first_apply_started = state_machine->apply_started[0].get_future();
  auto second_apply_started = state_machine->apply_started[1].get_future();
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

  ASSERT_TRUE(node_->Propose("first", [](const ApplyResult&) {}).ok());
  ASSERT_EQ(first_apply_started.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  const auto first_index = first_apply_started.get();
  ASSERT_EQ(node_->GetCommitIndex(), first_index);
  EXPECT_TRUE(state_machine->GetAppliedCommands().empty());

  const auto request_read = [&] {
    auto observed = std::make_shared<std::promise<std::vector<std::string>>>();
    auto result = observed->get_future();
    const auto status = node_->ReadIndex(
        [observed, state_machine] { observed->set_value(state_machine->GetAppliedCommands()); });
    EXPECT_TRUE(status.ok()) << status.ToString();
    return result;
  };
  auto first_read = request_read();

  ASSERT_TRUE(node_->Propose("second", [](const ApplyResult&) {}).ok());
  const auto commit_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (node_->GetCommitIndex() == first_index &&
         std::chrono::steady_clock::now() < commit_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_EQ(node_->GetCommitIndex(), first_index + 1);
  auto second_read = request_read();
  EXPECT_EQ(first_read.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);

  release_first.set_value();
  ASSERT_EQ(second_apply_started.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(second_apply_started.get(), first_index + 1);
  ASSERT_EQ(first_read.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(first_read.get(), std::vector<std::string>{"first"});
  EXPECT_EQ(second_read.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);

  release_second.set_value();
  ASSERT_EQ(second_read.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(second_read.get(), (std::vector<std::string>{"first", "second"}));
}
