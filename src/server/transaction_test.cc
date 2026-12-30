// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/transaction.h"

#include <gmock/gmock.h>

#include "base/logging.h"
#include "facade/facade_stats.h"
#include "server/acl/acl_commands_def.h"
#include "server/blocking_controller.h"
#include "server/command_registry.h"
#include "server/common.h"
#include "server/db_slice.h"
#include "server/engine_shard.h"
#include "server/engine_shard_set.h"
#include "server/memory_scope.h"
#include "server/namespaces.h"
#include "server/server_state.h"
#include "util/fibers/pool.h"
#include "util/fibers/synchronization.h"

namespace dfly {

using namespace std;
using namespace std::chrono_literals;
using namespace util;
using namespace testing;

constexpr size_t kNumThreads = 3;

class TransactionTest : public Test {
 protected:
  void SetUp() override;
  void TearDown() override;

  static void SetUpTestSuite() {
    ServerState::Init(kNumThreads, kNumThreads, nullptr, nullptr);
    facade::tl_facade_stats = new facade::FacadeStats;
  }

  static OpStatus Noop(Transaction*, EngineShard*) {
    return OpStatus::OK;
  }

  boost::intrusive_ptr<Transaction> MakeTx(const CommandId* cid, StringVec keys) {
    boost::intrusive_ptr<Transaction> tx(new Transaction{cid});
    auto argv = std::make_shared<CmdArgVec>();
    for (auto& k : keys)
      argv->emplace_back(k);
    arg_holders_.push_back({std::move(keys), argv});
    CmdArgList args{argv->data(), argv->size()};
    CHECK_EQ(OpStatus::OK, tx->InitByArgs(&namespaces->GetDefaultNamespace(), 0, args));
    return tx;
  }

  // Runs `f` on proactor `index` and returns its result.
  template <typename F> auto OnShard(unsigned index, F&& f) {
    return pp_->at(index)->Await(std::forward<F>(f));
  }

  // Polls `pred` on proactor `index` until it holds or `timeout` elapses, yielding between
  // checks so the shard fiber can make progress. Returns whether the condition was met.
  bool AwaitOnShard(unsigned index, std::function<bool()> pred,
                    std::chrono::milliseconds timeout = 5s) {
    return OnShard(index, [&]() -> bool {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      do {
        if (pred())
          return true;
        ThisFiber::SleepFor(5ms);
      } while (std::chrono::steady_clock::now() < deadline);
      return false;
    });
  }

  // Blocks the test for `d` while the shard proactors keep running (used to let a dropped
  // poll be processed). Paced from an otherwise idle proactor.
  void Quiesce(std::chrono::milliseconds d) {
    OnShard(kNumThreads - 1, [d] { ThisFiber::SleepFor(d); });
  }

  // Whether the poll of `tx`, coordinated from proactor `coord`, ran on shard `sid` and was
  // dropped, i.e. `tx` is still armed after the shard queue fiber processed the poll.
  bool PollDropped(Transaction* tx, unsigned sid, unsigned coord) {
    if (!AwaitOnShard(sid, [tx, sid] { return tx->DEBUG_IsArmedInShard(sid); }))
      return false;
    OnShard(coord, [] {});         // the coordinator has queued the poll
    shard_set->Await(sid, [] {});  // and the shard queue has run it
    return OnShard(sid, [tx, sid] { return tx->DEBUG_IsArmedInShard(sid); });
  }

  // Handle for a transaction parked mid-callback while holding running_tx_.
  struct InlineHold {
    fb2::Done parked, release;
    fb2::Fiber fiber;

    bool WaitParked(std::chrono::milliseconds t = 5s) {
      return parked.WaitFor(t);
    }
    void ReleaseAndJoin() {
      release.Notify();
      fiber.Join();
    }
  };

  // Drives `tx` on proactor `index` so that a concluding hop parks while still holding
  // running_tx_ (mimicking an in-callback snapshot/journal preemption). The hop may run inline
  // or on the shard queue fiber depending on CanRunInlined; either way running_tx_ is held while
  // parked. `prelude`, if set, runs earlier hops on the same thread before the parking hop.
  std::unique_ptr<InlineHold> ParkHoldingRunningTx(unsigned index, Transaction* tx,
                                                   std::function<void()> prelude = {}) {
    auto hold = std::make_unique<InlineHold>();
    InlineHold* h = hold.get();
    h->fiber = pp_->at(index)->LaunchFiber([tx, prelude = std::move(prelude), h] {
      if (prelude)
        prelude();
      tx->Execute(
          [h](Transaction*, EngineShard*) {
            h->parked.Notify();
            h->release.Wait();  // running_tx_ == tx while parked here
            return OpStatus::OK;
          },
          true);  // concluding hop
    });
    return hold;
  }

  std::unique_ptr<ProactorPool> pp_;
  // Keep argument backing storage alive for the duration of the test.
  std::vector<std::pair<StringVec, std::shared_ptr<CmdArgVec>>> arg_holders_;
};

void TransactionTest::SetUp() {
  pp_.reset(fb2::Pool::Epoll(kNumThreads));
  pp_->Run();
  pp_->AwaitBrief([](unsigned index, ProactorBase* p) {
    ServerState::Init(index, kNumThreads, nullptr, nullptr);
    if (facade::tl_facade_stats == nullptr) {
      facade::tl_facade_stats = new facade::FacadeStats;
    }
  });

  shard_set = new EngineShardSet(pp_.get());
  // Pass a no-op shard handler (not nullptr): the periodic shard-handler fiber would
  // otherwise invoke an empty std::function and crash if it fires during the test.
  shard_set->Init(kNumThreads, [] {});
}

void TransactionTest::TearDown() {
  shard_set->PreShutdown();
  shard_set->Shutdown();
  delete shard_set;
  shard_set = nullptr;

  pp_->Stop();
  pp_.reset();
}

// Reproduces a deadlock where the next hop of a continuation transaction (A) is
// silently dropped because an *inline* transaction (B) holds running_tx_ while
// its concluding callback preempts. Nothing re-drives the dropped poll, so A is
// stranded.
//
// Roles:
//   A: 2-hop, multi-shard (keys on shard 0 and shard 2). After hop1 it becomes
//      continuation_trans_ on each shard (removed from the txq).
//   B: 2-hop, single-shard on shard 0 (distinct key), coordinated from shard 0's
//      own thread -> runs inline. Its concluding hop parks while holding
//      running_tx_, simulating a snapshot/journal preemption inside RunCallback.
TEST_F(TransactionTest, ContinuationPollDroppedByInlineTx) {
  // Sanity check the key->shard mapping the scenario relies on.
  ASSERT_EQ(0u, Shard("x", shard_set->size()));
  ASSERT_EQ(2u, Shard("z", shard_set->size()));
  ASSERT_EQ(0u, Shard("a", shard_set->size()));

  static CommandId cid_a{"tx_test_a", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_b{"tx_test_b", 0, -1, 1, -1, acl::NONE};

  auto tx_a = MakeTx(&cid_a, {"x", "z"});  // multi-shard: shard 0 + shard 2
  auto tx_b = MakeTx(&cid_b, {"a"});       // single shard: shard 0

  // Phase 1: A's first (non-concluding) hop -> A becomes continuation on 0 and 2.
  OnShard(1, [&] { tx_a->Execute(Noop, false); });

  // Phase 2: drive B inline on shard 0. hop1 schedules B OOO into the txq; hop2 (concluding)
  // parks while holding running_tx_ on shard 0.
  auto b = ParkHoldingRunningTx(0, tx_b.get(), [&] { tx_b->Execute(Noop, false); });
  ASSERT_TRUE(b->WaitParked()) << "B's concluding hop never parked";

  // Phase 3: A's second (concluding) hop. Arms A on shards 0 and 2.
  //   shard 2: continuation poll runs A's hop2 -> ok.
  //   shard 0: PollExecution sees running_tx_=B and drops A's poll.
  // A's run_barrier never completes on shard 0, so this fiber blocks.
  fb2::Done a_done;
  auto fb_a = pp_->at(1)->LaunchFiber([&] {
    tx_a->Execute(Noop, true);
    a_done.Notify();
  });

  // Wait until A's hop2 has actually been armed (dispatched) on shard 0, then let the shard
  // fiber run and drop that poll.
  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_a->DEBUG_IsArmedInShard(0); }))
      << "A's hop2 was never armed on shard 0";
  Quiesce(50ms);

  // Phase 4: release B. Its hop2 concludes and clears running_tx_ on shard 0. Because B dropped
  // A's poll while it was running, B must re-drive the poll loop (needs_repoll_) on conclusion
  // and pick up A's stranded continuation.
  b->ReleaseAndJoin();

  // Phase 5: A's hop2 completes once B re-drives the dropped poll. Without the fix nothing
  // re-drives the continuation on shard 0 and A stays stranded forever.
  ASSERT_TRUE(a_done.WaitFor(5s))
      << "A's continuation hop was stranded: the dropped PollExecution on shard 0 "
         "was never replayed after running_tx_ cleared";

  fb_a.Join();
}

// Companion to ContinuationPollDroppedByInlineTx, but for an *awakened* blocking
// transaction (AWAKED_Q) rather than a continuation.
//
// A suspended blocking tx is removed from the txq (transaction.cc RunInShard). When it is
// later awakened, its action hop is polled *with itself as `trans`* and runs via the AWAKED_Q
// branch of PollExecutionInternal (step 1), which only executes when `trans != nullptr`.
//
// If an *inlined* tx holds running_tx_ across a mid-callback preemption when the awaken lands,
// PollExecution drops the poll. The deferred re-drive runs with trans == nullptr, so step 1 is
// skipped and the awakened tx is never re-run - it would be stranded (unlike a continuation, it
// is not recoverable by a generic re-drive).
//
// The fix (Transaction::CanRunInlined): a transaction refuses to inline while the shard has any
// blocked transactions. The tx that could preempt then runs on the shard's own queue fiber, so a
// concurrent awaken's poll queues behind it instead of racing it and being dropped.
//
// Roles:
//   BL: single-shard blocking tx on key "x" (shard 0). Schedules, then suspends via
//       WaitOnWatch; after being awakened it runs an action hop.
//   Z:  single-shard tx on key "a" (shard 0). Its concluding hop parks while holding
//       running_tx_, simulating a snapshot/journal preemption. Without the fix it would run
//       inline and drop BL's awaken poll; with the fix it is forced non-inline.
TEST_F(TransactionTest, AwakenedPollNotDroppedWhenBlockedTxPresent) {
  ASSERT_EQ(0u, Shard("x", shard_set->size()));
  ASSERT_EQ(0u, Shard("a", shard_set->size()));

  static CommandId cid_bl{"tx_test_bl", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_z{"tx_test_z", 0, -1, 1, -1, acl::NONE};

  auto tx_bl = MakeTx(&cid_bl, {"x"});
  auto tx_z = MakeTx(&cid_z, {"a"});

  auto ready_checker = [](EngineShard*, const DbContext&, std::string_view) {
    return KeyReadyResult::kReady;
  };

  // Phase 1: BL schedules a first hop, then suspends watching key "x".
  bool bl_blocked = false, bl_paused = false;
  fb2::Done bl_done;
  auto fb_bl = pp_->at(1)->LaunchFiber([&] {
    tx_bl->Execute(Noop, false);  // schedule + first (non-concluding) hop -> stays scheduled
    std::string key = "x";
    auto tp = Transaction::time_point::max();
    OpStatus st =
        tx_bl->WaitOnWatch(tp, std::string_view{key}, ready_checker, &bl_blocked, &bl_paused);
    ASSERT_EQ(OpStatus::OK, st);
    tx_bl->Execute(Noop, true);  // action hop after wakeup
    bl_done.Notify();
  });

  // Wait until BL is parked inside the blocking barrier (suspended, off the txq).
  ASSERT_TRUE(AwaitOnShard(0, [&] {
    return (tx_bl->DEBUG_GetLocalMask(0) & Transaction::WAS_SUSPENDED) != 0;
  })) << "BL never suspended";

  // Phase 2: try to drive Z inline on shard 0. Because BL is blocked on the shard, the fix
  // forces Z non-inline, so Z runs on the shard's queue fiber; its single concluding hop parks
  // there while holding running_tx_ (Z is not a continuation, so it doesn't block the awaken).
  auto z = ParkHoldingRunningTx(0, tx_z.get());
  ASSERT_TRUE(z->WaitParked()) << "Z's concluding hop never parked";

  // Phase 3: awaken BL on shard 0 while Z holds running_tx_. NotifyPending closes BL's
  // blocking barrier -> BL's coordinator wakes and dispatches its action hop poll to shard 0.
  // Since Z runs on the shard's own queue fiber (not inline), BL's poll queues behind it
  // instead of racing it; without the fix Z would inline and the poll would be dropped.
  OnShard(0, [&] {
    auto* bc = namespaces->GetDefaultNamespace().GetBlockingController(0);
    ASSERT_TRUE(bc != nullptr);
    bc->Awaken(0, "x");
    bc->NotifyPending();
  });

  // Give BL's coordinator time to wake and dispatch its action poll.
  Quiesce(50ms);

  // Phase 4: release Z. Its hop concludes and clears running_tx_ on shard 0; the shard fiber
  // then processes BL's queued awaken poll.
  z->ReleaseAndJoin();

  // Phase 5: BL's action hop completes. Without the fix, an inlined Z would have dropped the
  // awaken poll and BL would be stranded (a trans==nullptr re-drive cannot re-run an AWAKED_Q).
  ASSERT_TRUE(bl_done.WaitFor(5s))
      << "awakened BL was stranded: its PollExecution on shard 0 was never run";

  fb_bl.Join();
}

// Verifies Task 2.1 of issue #7458: an uncontended, concluding single-shard transaction with an
// empty tx-queue and no in-flight callback on the shard runs inline without ever registering an
// intent lock. If the old (always-Acquire) behavior were still in place, the key would appear
// locked (CheckLock would return false) from inside the callback itself.
TEST_F(TransactionTest, OptimisticFastPathSkipsLockTable) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));

  static CommandId cid{"tx_test_fastpath", 0, -1, 1, -1, acl::NONE};
  auto tx = MakeTx(&cid, {"a"});

  bool lock_free_during_cb = false;
  OnShard(1, [&] {
    tx->Execute(
        [&](Transaction* t, EngineShard* shard) {
          lock_free_during_cb =
              t->GetDbSlice(shard->shard_id()).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
          return OpStatus::OK;
        },
        true);
  });

  EXPECT_TRUE(lock_free_during_cb)
      << "fast path should run inline without ever registering an intent lock";
}

// Verifies Tasks 2.2/2.3/2.4 of issue #7458: while a transaction (Z) is mid-callback (running_tx_
// set, simulating a preemption) and never registered a real lock for its own key (fast path), a
// new *conflicting* transaction (W) scheduling on the same shard must lazily register Z's lock on
// its behalf, see the conflict, and queue behind it (not run out of order). Once Z concludes, it
// must release the lazily-registered lock (no leak), and W must then run.
TEST_F(TransactionTest, LazyLockConflictingKey) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));

  static CommandId cid_z{"tx_test_lz_z", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_w{"tx_test_lz_w", 0, -1, 1, -1, acl::NONE};

  auto tx_z = MakeTx(&cid_z, {"a"});
  auto tx_w = MakeTx(&cid_w, {"a"});  // same key -> conflicts with Z

  // Phase 1: park Z mid-callback on shard 0, holding running_tx_. Z is the very first scheduling
  // attempt on an empty, uncontended shard, so it takes the fast path and never registers a lock.
  auto z = ParkHoldingRunningTx(0, tx_z.get());
  ASSERT_TRUE(z->WaitParked()) << "Z's concluding hop never parked";

  ASSERT_TRUE(OnShard(0, [&] {
    return tx_z->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
  })) << "Z should not have registered a lock while merely parked, absent a rival scheduler";

  // Phase 2: schedule W on the same key from another thread. Because running_tx_ == Z on shard 0,
  // W must lazily register Z's lock before checking its own -> sees a conflict -> queues instead
  // of racing Z's still in-flight callback.
  std::atomic_bool w_ran{false};
  fb2::Done w_done;
  auto fb_w = pp_->at(1)->LaunchFiber([&] {
    tx_w->Execute(
        [&](Transaction*, EngineShard*) {
          w_ran.store(true, memory_order_relaxed);
          return OpStatus::OK;
        },
        true);
    w_done.Notify();
  });

  // Wait until W's scheduling attempt has landed on shard 0 and queued.
  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_w->DEBUG_GetTxqPosInShard(0) != TxQueue::kEnd; }))
      << "W was never scheduled (queued) on shard 0";

  EXPECT_FALSE(w_ran.load(memory_order_relaxed))
      << "W ran out of order while Z was still mid-callback";
  EXPECT_FALSE(tx_w->DEBUG_GetLocalMask(0) & Transaction::OUT_OF_ORDER)
      << "W should not be marked OUT_OF_ORDER: it conflicts with Z's (lazily locked) key";

  // Z's lock must now be visible: W's scheduling lazily registered it on Z's behalf.
  ASSERT_FALSE(OnShard(0, [&] {
    return tx_z->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
  })) << "Z's key lock was not lazily registered while it was mid-callback";

  // Phase 3: release Z. Its callback concludes, and because its lock was lazily registered by W,
  // it must release it (Task 2.4) instead of leaking it. This also drains the deferred poll so W
  // finally runs.
  z->ReleaseAndJoin();

  ASSERT_TRUE(w_done.WaitFor(5s)) << "W was never run after Z concluded";
  EXPECT_TRUE(w_ran.load(memory_order_relaxed));

  ASSERT_TRUE(OnShard(0, [&] {
    return tx_z->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
  })) << "lock leaked: still registered after both Z and W concluded";

  fb_w.Join();
}

// Companion to LazyLockConflictingKey: a transaction (V) scheduling on a *disjoint* key while Z is
// mid-callback must still see Z's lazily-registered lock (so the table stays accurate), but since
// its own key doesn't overlap, it must be marked OUT_OF_ORDER rather than forced into strict
// queue order. It only actually executes once Z concludes and releases running_tx_, since at most
// one callback may run per shard at a time.
TEST_F(TransactionTest, LazyLockDisjointKeyMarkedOutOfOrder) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));
  ASSERT_EQ(0u, Shard("x", shard_set->size()));

  static CommandId cid_z{"tx_test_lz2_z", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_v{"tx_test_lz2_v", 0, -1, 1, -1, acl::NONE};

  auto tx_z = MakeTx(&cid_z, {"a"});
  auto tx_v = MakeTx(&cid_v, {"x"});  // disjoint key, same shard

  auto z = ParkHoldingRunningTx(0, tx_z.get());
  ASSERT_TRUE(z->WaitParked()) << "Z's concluding hop never parked";

  fb2::Done v_done;
  auto fb_v = pp_->at(1)->LaunchFiber([&] {
    tx_v->Execute(Noop, true);
    v_done.Notify();
  });

  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_v->DEBUG_GetTxqPosInShard(0) != TxQueue::kEnd; }))
      << "V was never scheduled (queued) on shard 0";

  EXPECT_TRUE(tx_v->DEBUG_GetLocalMask(0) & Transaction::OUT_OF_ORDER)
      << "V should be marked OUT_OF_ORDER: its key is disjoint from Z's";

  z->ReleaseAndJoin();

  ASSERT_TRUE(v_done.WaitFor(5s)) << "V was never run after Z concluded";
  fb_v.Join();
}

TEST_F(TransactionTest, DeferredOutOfOrderPollBypassesContinuation) {
  static CommandId cid{"tx_test_ooo", 0, -1, 1, -1, acl::NONE};
  auto continuation = MakeTx(&cid, {"x", "z"});
  auto holder = MakeTx(&cid, {"a"});
  vector<string> keys;
  for (unsigned i = 0; keys.size() < 2; ++i) {
    string key = "disjoint" + to_string(i);
    if (Shard(key, shard_set->size()) == 0)
      keys.push_back(key);
  }
  auto first = MakeTx(&cid, {keys[0]});
  auto second = MakeTx(&cid, {keys[1]});

  OnShard(1, [&] { continuation->Execute(Noop, false); });
  auto parked = ParkHoldingRunningTx(0, holder.get());
  ASSERT_TRUE(parked->WaitParked());

  // A generic repoll cannot get past the continuation, even though the keys are unlocked.
  vector<Transaction*> order;
  auto record = [&](Transaction* tx, EngineShard*) {
    order.push_back(tx);
    return OpStatus::OK;
  };
  auto a = pp_->at(1)->LaunchFiber([&] { first->Execute(record, true); });
  EXPECT_TRUE(PollDropped(first.get(), 0, 1));

  // Replay runs the continuation first, unlinking its poll from between the two disjoint hops.
  auto middle = pp_->at(1)->LaunchFiber([&] { continuation->Execute(Noop, false); });
  EXPECT_TRUE(PollDropped(continuation.get(), 0, 1));
  auto b = pp_->at(1)->LaunchFiber([&] { second->Execute(record, true); });
  EXPECT_TRUE(PollDropped(second.get(), 0, 1));

  OnShard(0, [&] { EngineShard::tlocal()->PollExecution("duplicate", first.get()); });
  parked->ReleaseAndJoin();
  middle.Join();
  OnShard(0, [&] {
    EXPECT_EQ(EngineShard::tlocal()->GetContTx(), continuation.get());
    EXPECT_THAT(order, ElementsAre(first.get(), second.get()));
    for (const auto& key : keys)
      EXPECT_TRUE(first->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, key));
  });

  OnShard(1, [&] { continuation->Execute(Noop, true); });
  a.Join();
  b.Join();
}

TEST_F(TransactionTest, QueueScanRetiresDeferredPollsBeforeReuse) {
  static CommandId read{"tx_test_read", CO::READONLY, -1, 1, -1, acl::NONE};
  static CommandId exec{"EXEC", 0, -1, 1, -1, acl::NONE};
  auto holder = MakeTx(&read, {"a"});
  auto trigger = MakeTx(&read, {"x"});
  auto continuation = MakeTx(&read, {"x"});
  auto older = MakeTx(&read, {"x"});
  boost::intrusive_ptr<Transaction> reused(new Transaction(&exec));
  reused->StartMultiNonAtomic(Transaction::SHARD_LOCAL);
  string_view args[] = {"x"};

  auto parked = ParkHoldingRunningTx(0, holder.get());
  ASSERT_TRUE(parked->WaitParked());

  // All reads can run out of order. Replaying the first poll will also run the following
  // reads via the regular queue, before the replay loop reaches their deferred polls.
  auto submit = [&](Transaction* tx, Transaction::RunnableType cb) {
    OnShard(0, [&] {
      if (tx == reused.get()) {
        tx->MultiSwitchCmd(&read);
        ASSERT_EQ(tx->InitByArgs(&namespaces->GetDefaultNamespace(), 0, CmdArgList{args}),
                  OpStatus::OK);
      }
      tx->SingleHopAsync(cb);
    });
    EXPECT_TRUE(PollDropped(tx, 0, 0));
  };

  // Observe the lifetimes of both the poll that starts replay and the reads it picks up.
  auto live = make_shared<int>();
  auto queued = MakeTx(&read, {"x"});
  for (auto* tx : {trigger.get(), queued.get()})
    tx->SetTrackingCallback([live](Transaction*) {});
  submit(trigger.get(), Noop);
  submit(queued.get(), Noop);
  submit(reused.get(), Noop);

  fb2::Done entered, resume;
  auto cont = pp_->at(1)->LaunchFiber([&] {
    continuation->Execute(
        [&](Transaction*, EngineShard*) {
          entered.Notify();
          resume.Wait();
          return OpStatus::OK;
        },
        false);
  });
  EXPECT_TRUE(PollDropped(continuation.get(), 0, 1));
  parked->release.Notify();
  ASSERT_TRUE(entered.WaitFor(5s));
  trigger.reset();
  queued.reset();
  EXPECT_EQ(live.use_count(), 1);

  // The squasher can already reuse its transaction while the scan is parked. The new
  // command must queue behind the older poll instead of inheriting the first command's place.
  vector<Transaction*> order;
  auto record = [&](Transaction* tx, EngineShard*) {
    order.push_back(tx);
    return OpStatus::OK;
  };
  submit(older.get(), record);
  submit(reused.get(), record);
  resume.Notify();
  parked->fiber.Join();
  cont.Join();
  EXPECT_THAT(order, ElementsAre(older.get(), reused.get()));
  OnShard(1, [&] { continuation->Execute(Noop, true); });
}

// Same as LazyLockDisjointKeyMarkedOutOfOrder, but Z is driven by SingleHopAsync (async squashed
// commands, used when tiering is on) instead of Execute. Z runs optimistically inline and parks
// while holding running_tx_ (like a snapshot OnChange waiting for tiered reads), so V's poll on
// shard 0 is deferred via needs_repoll_. Once Z concludes, SingleHopAsync must re-drive that poll,
// otherwise V is stranded in the tx queue until an unrelated transaction polls shard 0.
TEST_F(TransactionTest, SingleHopAsyncDrainsDeferredPoll) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));
  ASSERT_EQ(0u, Shard("x", shard_set->size()));

  static CommandId cid_z{"tx_test_async_z", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_v{"tx_test_async_v", 0, -1, 1, -1, acl::NONE};

  auto tx_z = MakeTx(&cid_z, {"a"});
  auto tx_v = MakeTx(&cid_v, {"x"});  // disjoint key, same shard

  // Phase 1: Z's async hop runs inline on shard 0's thread and parks holding running_tx_.
  InlineHold z;
  z.fiber = pp_->at(0)->LaunchFiber([&] {
    tx_z->SingleHopAsync([&](Transaction*, EngineShard*) {
      z.parked.Notify();
      z.release.Wait();  // running_tx_ == Z while parked here
      return OpStatus::OK;
    });
  });
  ASSERT_TRUE(z.WaitParked()) << "Z's async hop never parked";

  // Phase 2: V schedules on shard 0 from another thread. It is queued behind Z and its poll is
  // deferred because Z holds running_tx_.
  fb2::Done v_done;
  auto fb_v = pp_->at(1)->LaunchFiber([&] {
    tx_v->Execute(Noop, true);
    v_done.Notify();
  });

  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_v->DEBUG_GetTxqPosInShard(0) != TxQueue::kEnd; }))
      << "V was never scheduled (queued) on shard 0";
  Quiesce(50ms);  // let V's poll land on shard 0 and be deferred

  // Phase 3: release Z. Its optimistic async hop concludes and must drain the deferred poll.
  z.ReleaseAndJoin();
  EXPECT_TRUE(tx_z->DEBUG_GetLocalMask(0) & Transaction::OPTIMISTIC_EXECUTION)
      << "Z was expected to run optimistically during scheduling";

  bool v_ran = v_done.WaitFor(5s);
  if (!v_ran)  // unstick V so the test fails instead of hanging
    OnShard(0, [] { EngineShard::tlocal()->PollExecution("test_unstick", nullptr); });
  fb_v.Join();
  ASSERT_TRUE(v_ran) << "V was stranded: the poll deferred by Z's async hop was never replayed";
}

// T is blocked on shards 0 and 2 and woken on shard 2. Its action hop poll on shard 0 is dropped
// while X, run by a drain on a connection fiber, holds running_tx_. A repoll without trans does
// not reach T, so the drain must replay the poll with T.
TEST_F(TransactionTest, BlockedTxPollDroppedDuringReplay) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));
  ASSERT_EQ(0u, Shard("x", shard_set->size()));
  ASSERT_EQ(2u, Shard("z", shard_set->size()));

  static CommandId cid_t{"tx_test_rp_t", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_h{"tx_test_rp_h", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_x{"tx_test_rp_x", 0, -1, 1, -1, acl::NONE};

  auto tx_t = MakeTx(&cid_t, {"x", "z"});
  auto tx_h = MakeTx(&cid_h, {"a"});
  auto tx_x = MakeTx(&cid_x, {"a"});

  // T: first hop, then it watches once t_watch fires, then its action hop.
  fb2::Done t_first_hop, t_watch, t_done;
  auto fb_t = pp_->at(1)->LaunchFiber([&] {
    tx_t->Execute(Noop, false);
    t_first_hop.Notify();
    t_watch.Wait();
    auto ready = [](EngineShard*, const DbContext&, std::string_view) {
      return KeyReadyResult::kReady;
    };
    bool blocked = false, paused = false;
    auto tp = Transaction::time_point::max();
    ASSERT_EQ(OpStatus::OK,
              tx_t->WaitOnWatch(tp, Transaction::kShardArgs, ready, &blocked, &paused));
    tx_t->Execute(Noop, true);
    t_done.Notify();
  });
  ASSERT_TRUE(t_first_hop.WaitFor(5s));

  // H parks inline holding running_tx_: the polls of T's watch hop and X's first hop drop.
  auto h = ParkHoldingRunningTx(0, tx_h.get());
  ASSERT_TRUE(h->WaitParked());
  t_watch.Notify();
  ASSERT_TRUE(PollDropped(tx_t.get(), 0, 1));

  fb2::Done x_parked, x_release, x_last;
  auto fb_x = pp_->at(1)->LaunchFiber([&] {
    tx_x->Execute(
        [&](Transaction*, EngineShard*) {
          x_parked.Notify();
          x_release.Wait();
          return OpStatus::OK;
        },
        false);
    x_last.Wait();
    tx_x->Execute(Noop, true);
  });
  ASSERT_TRUE(PollDropped(tx_x.get(), 0, 1));

  // H's drain runs T's watch hop and parks X. T's action hop poll drops and X stays the
  // continuation.
  h->release.Notify();
  ASSERT_TRUE(x_parked.WaitFor(5s));
  OnShard(2, [] {
    auto* bc = namespaces->GetDefaultNamespace().GetBlockingController(2);
    bc->Awaken(0, "z");
    bc->NotifyPending();
  });
  ASSERT_TRUE(PollDropped(tx_t.get(), 0, 1));
  x_release.Notify();
  h->fiber.Join();

  bool t_ran = t_done.WaitFor(5s);
  if (!t_ran)  // unstick T so the test fails instead of hanging
    shard_set->Await(0, [&] { EngineShard::tlocal()->PollExecution("test_unstick", tx_t.get()); });
  fb_t.Join();
  EXPECT_TRUE(t_ran) << "T was stranded on shard 0";
  x_last.Notify();
  fb_x.Join();
}

// T is blocked on shard 0 and woken there, but its action hop poll is dropped because a fiber
// other than the shard queue fiber holds running_tx_, e.g. a drain replaying another blocked
// transaction. The holder's drain must replay the poll with T. Until T runs, its shard's
// HasAwakedTransaction() also stops the tx queue.
TEST_F(TransactionTest, AwakenedTxPollDroppedWhileRunning) {
  ASSERT_EQ(0u, Shard("x", shard_set->size()));

  static CommandId cid_t{"tx_test_aw_t", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_h{"tx_test_aw_h", 0, -1, 1, -1, acl::NONE};

  auto tx_t = MakeTx(&cid_t, {"x"});
  auto tx_h = MakeTx(&cid_h, {"a"});  // only stands for the holder of running_tx_

  fb2::Done t_done;
  auto fb_t = pp_->at(1)->LaunchFiber([&] {
    tx_t->Execute(Noop, false);
    auto ready = [](EngineShard*, const DbContext&, std::string_view) {
      return KeyReadyResult::kReady;
    };
    bool blocked = false, paused = false;
    auto tp = Transaction::time_point::max();
    ASSERT_EQ(OpStatus::OK,
              tx_t->WaitOnWatch(tp, Transaction::kShardArgs, ready, &blocked, &paused));
    tx_t->Execute(Noop, true);
    t_done.Notify();
  });

  auto blocking_controller = [] {
    return namespaces->GetDefaultNamespace().GetBlockingController(0);
  };
  ASSERT_TRUE(AwaitOnShard(0, [&] {
    auto* bc = blocking_controller();
    return bc && bc->HasBlockedTransactions();
  }));

  // Wake T, then hold running_tx_ from this fiber before T's action hop poll runs.
  OnShard(0, [&] {
    auto* bc = blocking_controller();
    bc->Awaken(0, "x");
    bc->NotifyPending();
    EngineShard::tlocal()->set_running_tx(tx_h.get());
  });
  ASSERT_TRUE(PollDropped(tx_t.get(), 0, 1));

  // Release running_tx_ and drain, as a holder off the shard queue does when done.
  OnShard(0, [] {
    EngineShard* shard = EngineShard::tlocal();
    shard->set_running_tx(nullptr);
    shard->PollExecutionIfDeferred();
  });

  bool t_ran = t_done.WaitFor(5s);
  if (!t_ran)  // unstick T so the test fails instead of hanging
    shard_set->Await(0, [&] { EngineShard::tlocal()->PollExecution("test_unstick", tx_t.get()); });
  fb_t.Join();
  EXPECT_TRUE(t_ran) << "T awakened on shard 0 was stranded";
}

namespace {

TypeMemDeltas DeltaDiff(const TypeMemDeltas& before, const TypeMemDeltas& after) {
  TypeMemDeltas diffs = after;
  for (size_t i = 0; i < before.size(); ++i)
    diffs[i] -= before[i];
  return diffs;
}

void AllButOneDeltaIs(const TypeMemDeltas& deltas, size_t pos, int64_t expected) {
  ASSERT_GT(deltas.size(), pos);
  for (size_t i = 0; i < deltas.size(); ++i)
    if (i == pos)
      ASSERT_EQ(deltas[i], expected);
    else
      ASSERT_EQ(deltas[i], 0);
}

template <typename F> auto WithMemTrack(int obj_type, F f) {
  MemoryScope scope(obj_type);
  return f();
}

}  // namespace

TEST_F(TransactionTest, DeltaChanges) {
  OnShard(0, [] {
    const auto shard = EngineShard::tlocal();
    const auto mr = shard->memory_resource();
    void* p = nullptr;
    const auto before = shard->type_mem_delta();
    WithMemTrack(OBJ_STRING, [&] { p = mr->allocate(1024); });
    AllButOneDeltaIs(DeltaDiff(before, shard->type_mem_delta()), OBJ_STRING, 1024);
    mr->deallocate(p, 1024);
  });
}

TEST_F(TransactionTest, DeltaAllocAndFree) {
  OnShard(0, [] {
    const auto shard = EngineShard::tlocal();
    const auto mr = shard->memory_resource();
    void* p = mr->allocate(1024);
    const auto before = shard->type_mem_delta();
    WithMemTrack(OBJ_LIST, [&] { mr->deallocate(p, 1024); });
    AllButOneDeltaIs(DeltaDiff(before, shard->type_mem_delta()), OBJ_LIST, -1024);
  });
}

TEST_F(TransactionTest, DeltaSuspendResume) {
  OnShard(0, [] {
    const auto shard = EngineShard::tlocal();
    const auto mr = shard->memory_resource();

    const auto before = shard->type_mem_delta();
    void* p = nullptr;
    void* q = nullptr;

    {
      MemoryScope scope_for_string{OBJ_STRING};
      p = mr->allocate(1024);

      scope_for_string.Suspend();

      q = mr->allocate(128);

      scope_for_string.Resume();
    }

    const auto diff = DeltaDiff(before, shard->type_mem_delta());
    AllButOneDeltaIs(diff, OBJ_STRING, 1024);

    mr->deallocate(p, 1024);
    mr->deallocate(q, 128);
  });
}

}  // namespace dfly
