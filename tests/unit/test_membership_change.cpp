#include <chrono>
#include <filesystem>
#include <memory>
#include <thread>

#include "rollingraft/raft_node.h"

#include "mock/mock_network.h"
#include "mock/mock_persister.h"
#include "mock/mock_state_machine.h"
#include "test_port.h"
#include <gtest/gtest.h>

using namespace rollingraft;

/**
 * Membership change tests.
 */

class MembershipChangeTest : public ::testing::Test {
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
    // Note: ParseNodeId extracts port number as node ID
    // So node ID should match the port (8001, 8002, etc.)
    RaftNodeConfig config;
    config.node_id = 8000 + id;  // Node ID = port number
    config.listen_addr = "127.0.0.1:" + std::to_string(ports_[id]);
    config.election_timeout_ms = 300;
    config.heartbeat_interval_ms = 100;
    config.data_dir = "/tmp/raft_test_node_" + std::to_string(id);

    for (NodeId peer_id : peers) {
      config.peers.push_back("127.0.0.1:" + std::to_string(ports_[peer_id]));
      config.peer_node_ids.push_back(8000 + peer_id);
    }

    config.network_factory = [] { return std::make_unique<MockNetworkTransport>(); };
    config.persister_factory = []() -> std::unique_ptr<Persister> { return nullptr; };
    return config;
  }

  void StartSingleNodeLeader(const std::vector<NodeId>& learners = {}) {
    auto config = MakeConfig(1, {});
    config.pre_vote_enabled = false;
    config.election_timeout_ms = 50;
    config.heartbeat_interval_ms = 20;
    if (!learners.empty()) {
      PersistentState state{};
      state.cluster_version = 1;
      state.cluster_nodes = {config.node_id};
      state.cluster_learners = learners;
      config.data_dir = std::filesystem::temp_directory_path().string();
      config.persister_factory = [state] {
        auto persister = std::make_unique<MockPersister>();
        EXPECT_TRUE(persister->SaveState(state).ok());
        return persister;
      };
    }
    node_ = std::make_unique<RaftNode>(config, sm_);
    const auto status = node_->Start();
    ASSERT_TRUE(status.ok()) << status.ToString();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!node_->IsLeader() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(node_->IsLeader());
  }

  std::shared_ptr<MockStateMachine> sm_;
  std::unique_ptr<RaftNode> node_;
  std::vector<uint16_t> ports_;
};

TEST_F(MembershipChangeTest, GetConfig_InitiallyContainsSelfAndPeers) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);

  // Can get config before start
  // Note: ParseNodeId extracts port number as ID (8001, 8002, 8003)
  auto cluster_config = node_->GetConfig();
  EXPECT_EQ(cluster_config.nodes.size(), 3);
  EXPECT_TRUE(cluster_config.Contains(8001));  // self (port 8001)
  EXPECT_TRUE(cluster_config.Contains(8002));  // peer (port 8002)
  EXPECT_TRUE(cluster_config.Contains(8003));  // peer (port 8003)
  EXPECT_EQ(cluster_config.GetMajority(), 2);  // 3 nodes -> majority = 2
}

TEST_F(MembershipChangeTest, AddNode_RejectedIfNotLeader) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  const auto startup = node_->Start();
  ASSERT_TRUE(startup.ok()) << startup.ToString();
  const auto before = node_->GetConfig();
  constexpr NodeId candidate = 8004;
  ASSERT_FALSE(before.Contains(candidate));

  const auto status = node_->AddNode(candidate, "127.0.0.1:9004");
  EXPECT_TRUE(status.IsNotLeader()) << status.ToString();
  EXPECT_EQ(node_->GetConfig().nodes, before.nodes);
}

TEST_F(MembershipChangeTest, RemoveNode_RejectedIfNotLeader) {
  auto config = MakeConfig(1, {2, 3});
  node_ = std::make_unique<RaftNode>(config, sm_);
  const auto startup = node_->Start();
  ASSERT_TRUE(startup.ok()) << startup.ToString();
  const auto before = node_->GetConfig();
  const NodeId voter = config.peer_node_ids.front();
  ASSERT_TRUE(before.Contains(voter));

  const auto status = node_->RemoveNode(voter);
  EXPECT_TRUE(status.IsNotLeader()) << status.ToString();
  EXPECT_EQ(node_->GetConfig().nodes, before.nodes);
}

TEST_F(MembershipChangeTest, AddNode_LeaderRejectsExistingVoter) {
  ASSERT_NO_FATAL_FAILURE(StartSingleNodeLeader());
  const auto voters = node_->GetConfig().nodes;
  ASSERT_EQ(voters.size(), 1u);

  const auto status = node_->AddNode(voters.front(), "127.0.0.1:9002");
  ASSERT_FALSE(status.ok());
  EXPECT_EQ(status.GetMessage(), "Node already in cluster");
  EXPECT_EQ(node_->GetConfig().nodes, voters);
}

TEST_F(MembershipChangeTest, RemoveNode_LeaderRejectsUnknownVoter) {
  ASSERT_NO_FATAL_FAILURE(StartSingleNodeLeader());
  const auto before = node_->GetConfig();
  constexpr NodeId unknown_voter = 99;
  ASSERT_FALSE(before.Contains(unknown_voter));

  const auto status = node_->RemoveNode(unknown_voter);
  ASSERT_FALSE(status.ok());
  EXPECT_EQ(status.GetMessage(), "Node not in cluster");
  EXPECT_EQ(node_->GetConfig().nodes, before.nodes);
}

TEST_F(MembershipChangeTest, LeaderRejectsChangesWhileAddIsPending) {
  ASSERT_NO_FATAL_FAILURE(StartSingleNodeLeader());
  const auto before = node_->GetConfig();
  ASSERT_EQ(before.nodes.size(), 1u);
  const auto commit_index = node_->GetCommitIndex();

  constexpr NodeId first_candidate = 8004;
  constexpr NodeId second_candidate = 8005;
  // The mock transport never acknowledges replication of the new configuration.
  const auto first_add = node_->AddNode(first_candidate, "127.0.0.1:9004");
  ASSERT_TRUE(first_add.ok()) << first_add.ToString();
  ASSERT_EQ(node_->GetCommitIndex(), commit_index);

  const auto second_add = node_->AddNode(second_candidate, "127.0.0.1:9005");
  ASSERT_FALSE(second_add.ok());
  EXPECT_EQ(second_add.GetMessage(),
            "A membership change is already in progress; wait for it to commit");

  const auto remove = node_->RemoveNode(before.nodes.front());
  ASSERT_FALSE(remove.ok());
  EXPECT_EQ(remove.GetMessage(),
            "A membership change is already in progress; wait for it to commit");
  EXPECT_TRUE(node_->IsLeader());
  EXPECT_EQ(node_->GetConfig().nodes, before.nodes);
  EXPECT_EQ(node_->GetCommitIndex(), commit_index);
}

TEST_F(MembershipChangeTest, LeaderRejectsLearnerChangesWhileAddIsPending) {
  constexpr NodeId learner = 8002;
  ASSERT_NO_FATAL_FAILURE(StartSingleNodeLeader({learner}));
  const auto before = node_->GetConfig();
  ASSERT_TRUE(before.IsLearner(learner));
  const auto commit_index = node_->GetCommitIndex();

  constexpr NodeId candidate = 8004;
  const auto first_add = node_->AddNode(candidate, "127.0.0.1:9004");
  ASSERT_TRUE(first_add.ok()) << first_add.ToString();
  ASSERT_EQ(node_->GetCommitIndex(), commit_index);

  constexpr NodeId new_learner = 8005;
  const auto add_learner = node_->AddLearner(new_learner, "127.0.0.1:9005");
  ASSERT_FALSE(add_learner.ok());
  EXPECT_EQ(add_learner.GetMessage(),
            "A membership change is already in progress; wait for it to commit");

  const auto promote = node_->PromoteLearner(learner);
  ASSERT_FALSE(promote.ok());
  EXPECT_EQ(promote.GetMessage(),
            "A membership change is already in progress; wait for it to commit");
  const auto after = node_->GetConfig();
  EXPECT_EQ(after.nodes, before.nodes);
  EXPECT_EQ(after.learners, before.learners);
  EXPECT_EQ(node_->GetCommitIndex(), commit_index);
}

// Note: Testing successful membership change requires:
// 1. Becoming leader (need vote responses)
// 2. Log replication to apply config change
// These require more complex test setup.
// See integration tests for complete membership change testing.
