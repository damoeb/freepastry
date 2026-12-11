package rice.pastry.join;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import rice.pastry.join.JoinStateMachine.AcceptedAnswerReceived;
import rice.pastry.join.JoinStateMachine.Action;
import rice.pastry.join.JoinStateMachine.AdoptAnswer;
import rice.pastry.join.JoinStateMachine.CancelJoinRetries;
import rice.pastry.join.JoinStateMachine.CancelRetryTimer;
import rice.pastry.join.JoinStateMachine.EnsureRetryTimer;
import rice.pastry.join.JoinStateMachine.Event;
import rice.pastry.join.JoinStateMachine.HandOverReadiness;
import rice.pastry.join.JoinStateMachine.JoinInitiated;
import rice.pastry.join.JoinStateMachine.JoinRequestDue;
import rice.pastry.join.JoinStateMachine.LeafSetMemberAdded;
import rice.pastry.join.JoinStateMachine.LeafSetMemberLost;
import rice.pastry.join.JoinStateMachine.LeafSetView;
import rice.pastry.join.JoinStateMachine.MemberDeclaredFaulty;
import rice.pastry.join.JoinStateMachine.NodeReadyChanged;
import rice.pastry.join.JoinStateMachine.Phase;
import rice.pastry.join.JoinStateMachine.ProbeAnswered;
import rice.pastry.join.JoinStateMachine.ProbeWanted;
import rice.pastry.join.JoinStateMachine.ProbingRequested;
import rice.pastry.join.JoinStateMachine.RetryDue;
import rice.pastry.join.JoinStateMachine.SendProbe;
import rice.pastry.join.JoinStateMachine.StallDetected;

/**
 * The invariants of {@link JoinStateMachine}, over random sequences of events. The handles are small integers, so that
 * a sequence names the same member more than once.
 */
class JoinStateMachinePropertyTest {

  private static final int MEMBER_COUNT = 10;
  private static final int MAX_WINDOW_SIZE = 8;

  /** a boolean supplier that counts how often the machine asked it */
  static final class CountingSupplier implements BooleanSupplier {
    final boolean answer;
    final AtomicInteger askCount = new AtomicInteger();

    CountingSupplier(boolean answer) {
      this.answer = answer;
    }

    @Override
    public boolean getAsBoolean() {
      askCount.incrementAndGet();
      return answer;
    }
  }

  /** an event with the suppliers it was built with, so that a test can see what was asked */
  record Step(Event<Integer> event, CountingSupplier isNodeReady, CountingSupplier isSenderAuthenticated) {}

  @Provide
  Arbitrary<LeafSetView<Integer>> views() {
    Arbitrary<Integer> member = Arbitraries.integers().between(0, MEMBER_COUNT - 1);
    return Combinators.combine(
        member.list().ofMaxSize(MAX_WINDOW_SIZE),
        Arbitraries.of(true, false),
        Arbitraries.of(true, false),
        member.injectNull(0.3),
        member.injectNull(0.3))
        .as(LeafSetView::new);
  }

  /** a view whose window names at least one member, built so, not filtered */
  @Provide
  Arbitrary<LeafSetView<Integer>> nonEmptyViews() {
    Arbitrary<Integer> member = Arbitraries.integers().between(0, MEMBER_COUNT - 1);
    return Combinators.combine(
        member.list().ofMinSize(1).ofMaxSize(MAX_WINDOW_SIZE),
        Arbitraries.of(true, false),
        Arbitraries.of(true, false),
        member.injectNull(0.3),
        member.injectNull(0.3))
        .as(LeafSetView::new);
  }

  /** a view that is neither complete nor a full window, so that no answer to it can end the probing */
  @Provide
  Arbitrary<LeafSetView<Integer>> growingViews() {
    Arbitrary<Integer> member = Arbitraries.integers().between(0, MEMBER_COUNT - 1);
    return Combinators.combine(member.list().ofMaxSize(MAX_WINDOW_SIZE), member.injectNull(0.3), member.injectNull(0.3))
        .as((window, leftEdge, rightEdge) -> new LeafSetView<>(window, false, false, leftEdge, rightEdge));
  }

  /**
   * Steps that leave a fresh machine in {@code IDLE}: nothing that starts a join, a probing or makes the node ready,
   * and no leaf set event that could hand over.
   */
  @Provide
  Arbitrary<Step> stepsThatKeepIdle() {
    Arbitrary<Integer> member = Arbitraries.integers().between(0, MEMBER_COUNT - 1);
    Arbitrary<Boolean> flag = Arbitraries.of(true, false);
    return Arbitraries.oneOf(
        Arbitraries.just(plain(new JoinInitiated<>(false))),
        flag.map(hasTarget -> plain(new JoinRequestDue<>(hasTarget))),
        Combinators.combine(flag, flag).as((isReady, isAuthenticated) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          CountingSupplier authenticated = new CountingSupplier(isAuthenticated);
          return new Step(new AcceptedAnswerReceived<>(ready, authenticated), ready, authenticated);
        }),
        Arbitraries.just(plain(new StallDetected<>())),
        Combinators.combine(member, views(), flag).as((who, view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new ProbeAnswered<>(who, view, ready), ready, null);
        }),
        member.map(who -> plain(new ProbeWanted<>(who))),
        Combinators.combine(member, flag).as((who, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new LeafSetMemberAdded<>(who, ready), ready, null);
        }),
        Combinators.combine(views(), flag).as((view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new RetryDue<>(view, ready), ready, null);
        }),
        Arbitraries.just(plain(new NodeReadyChanged<>(false))));
  }

  /** Steps that leave a joining machine in {@code JOINING}: everything that keeps idle, plus the leaf set events. */
  @Provide
  Arbitrary<Step> stepsThatKeepJoining() {
    return Arbitraries.oneOf(
        stepsThatKeepIdle(),
        Combinators.combine(views(), Arbitraries.of(true, false)).as((view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new LeafSetMemberLost<>(view, ready), ready, null);
        }),
        Combinators.combine(views(), Arbitraries.of(true, false)).as((view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new MemberDeclaredFaulty<>(view, ready), ready, null);
        }));
  }

  /** a history after which the machine is in {@code IDLE} or {@code JOINING}, built so, not filtered */
  @Provide
  Arbitrary<List<Step>> historiesBeforeAnAnswerWasAccepted() {
    Arbitrary<List<Step>> idle = stepsThatKeepIdle().list().ofMaxSize(20);
    Arbitrary<List<Step>> joining =
        Combinators.combine(stepsThatKeepIdle().list().ofMaxSize(10), stepsThatKeepJoining().list().ofMaxSize(20))
            .as((beforeJoin, afterJoin) -> {
              List<Step> history = new ArrayList<>(beforeJoin);
              history.add(plain(new JoinInitiated<>(true)));
              history.addAll(afterJoin);
              return history;
            });
    return Arbitraries.oneOf(idle, joining);
  }

  /** a history after which the machine is probing, built so, not filtered: any history, probing requested, then answers that cannot end it */
  @Provide
  Arbitrary<List<Step>> historiesEndingInProbing() {
    Arbitrary<Integer> member = Arbitraries.integers().between(0, MEMBER_COUNT - 1);
    return Combinators.combine(
            stepLists(),
            views(),
            Combinators.combine(member, growingViews()).as(Map::entry).list().ofMaxSize(10))
        .as((history, view, answers) -> {
          List<Step> steps = new ArrayList<>(history);
          steps.add(plain(new ProbingRequested<>(view)));
          for (Map.Entry<Integer, LeafSetView<Integer>> answer : answers) {
            CountingSupplier notReady = new CountingSupplier(false);
            steps.add(new Step(new ProbeAnswered<>(answer.getKey(), answer.getValue(), notReady), notReady, null));
          }
          return steps;
        });
  }

  @Provide
  Arbitrary<Step> steps() {
    Arbitrary<Integer> member = Arbitraries.integers().between(0, MEMBER_COUNT - 1);
    Arbitrary<Boolean> flag = Arbitraries.of(true, false);
    return Arbitraries.oneOf(
        flag.map(hasBootstrap -> plain(new JoinInitiated<>(hasBootstrap))),
        flag.map(hasTarget -> plain(new JoinRequestDue<>(hasTarget))),
        Combinators.combine(flag, flag).as((isReady, isAuthenticated) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          CountingSupplier authenticated = new CountingSupplier(isAuthenticated);
          return new Step(new AcceptedAnswerReceived<>(ready, authenticated), ready, authenticated);
        }),
        views().map(view -> plain(new ProbingRequested<>(view))),
        Arbitraries.just(plain(new StallDetected<>())),
        Combinators.combine(member, views(), flag).as((who, view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new ProbeAnswered<>(who, view, ready), ready, null);
        }),
        member.map(who -> plain(new ProbeWanted<>(who))),
        Combinators.combine(member, flag).as((who, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new LeafSetMemberAdded<>(who, ready), ready, null);
        }),
        Combinators.combine(views(), flag).as((view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new LeafSetMemberLost<>(view, ready), ready, null);
        }),
        Combinators.combine(views(), flag).as((view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new MemberDeclaredFaulty<>(view, ready), ready, null);
        }),
        Combinators.combine(views(), flag).as((view, isReady) -> {
          CountingSupplier ready = new CountingSupplier(isReady);
          return new Step(new RetryDue<>(view, ready), ready, null);
        }),
        flag.map(isReady -> plain(new NodeReadyChanged<>(isReady))));
  }

  @Provide
  Arbitrary<List<Step>> stepLists() {
    return steps().list().ofMaxSize(40);
  }

  private static Step plain(Event<Integer> event) {
    return new Step(event, null, null);
  }

  /** the state of the machine, to see that an event changed nothing */
  record Snapshot(Phase phase, int joinAttempt, Set<Integer> answered) {
    static Snapshot of(JoinStateMachine<Integer> machine) {
      return new Snapshot(machine.phase(), machine.joinAttempt(), machine.answeredMembers());
    }
  }

  @Property
  void anAcceptedAnswerIsAdoptedOnlyWhileJoiningAndItChangesNoState(
      @ForAll("stepLists") List<Step> history, @ForAll boolean isNodeReady, @ForAll boolean isSenderAuthenticated) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    Snapshot before = Snapshot.of(machine);
    CountingSupplier ready = new CountingSupplier(isNodeReady);
    CountingSupplier authenticated = new CountingSupplier(isSenderAuthenticated);

    List<Action<Integer>> actions = machine.handle(new AcceptedAnswerReceived<>(ready, authenticated));

    boolean isAdopted = before.phase() == Phase.JOINING && !isNodeReady && isSenderAuthenticated;
    assertEquals(1, actions.size());
    assertEquals(isAdopted, actions.get(0) instanceof AdoptAnswer<Integer>);
    assertEquals(before, Snapshot.of(machine), "the adoption changes the state with ProbingRequested, not with the answer");
    assertEquals(before.phase() == Phase.JOINING ? 1 : 0, ready.askCount.get(), "the node is asked for its ready state only while joining");
    assertEquals(before.phase() == Phase.JOINING && !isNodeReady ? 1 : 0, authenticated.askCount.get(), "the sender is checked only for an answer that would be taken");
  }

  @Property
  void aProbeRequestIsSentOnlyWhileProbing(@ForAll("stepLists") List<Step> history, @ForAll("steps") Step step) {
    JoinStateMachine<Integer> machine = machineAfter(history);

    List<Action<Integer>> actions = machine.handle(step.event());

    for (Action<Integer> action : actions) {
      if (action instanceof SendProbe<Integer> probe && !probe.isReply()) {
        assertTrue(machine.isProbing(), "a probe request went out in " + machine.phase() + " after " + step.event());
      }
    }
  }

  @Property
  void readinessIsHandedOverOnlyAfterEveryMemberAnswered(@ForAll("stepLists") List<Step> steps) {
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    Set<Integer> heardSinceProbingStarted = new HashSet<>();
    for (Step step : steps) {
      Phase phaseBefore = machine.phase();
      List<Action<Integer>> actions = machine.handle(step.event());
      if (step.event() instanceof ProbingRequested<Integer> && phaseBefore != Phase.PROBING_LEAF_SET) {
        heardSinceProbingStarted.clear();
      }
      if (step.event() instanceof ProbeAnswered<Integer> answer) {
        heardSinceProbingStarted.add(answer.member());
      }
      if (actions.stream().anyMatch(action -> action instanceof HandOverReadiness<Integer>)) {
        LeafSetView<Integer> view = viewOf(step.event());
        assertTrue(view.isComplete() || view.hasFullWindow(), "a leaf set that is still growing");
        assertTrue(heardSinceProbingStarted.containsAll(view.window()), "handed over before " + view.window() + " all answered: " + heardSinceProbingStarted);
        assertFalse(step.isNodeReady().answer, "the node is ready already");
        assertTrue(step.isNodeReady().askCount.get() >= 1);
      }
    }
  }

  @Property
  void probingStartsOnceAndForgetsTheOldAnswers(@ForAll("stepLists") List<Step> history, @ForAll("views") LeafSetView<Integer> view) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    Snapshot before = Snapshot.of(machine);

    List<Action<Integer>> actions = machine.handle(new ProbingRequested<>(view));

    if (before.phase() == Phase.PROBING_LEAF_SET) {
      assertEquals(List.of(), actions);
      assertEquals(before, Snapshot.of(machine));
      return;
    }
    assertEquals(Phase.PROBING_LEAF_SET, machine.phase());
    assertEquals(Set.of(), machine.answeredMembers());
    assertEquals(before.joinAttempt(), machine.joinAttempt());
    int offset = before.phase() == Phase.JOINING ? 1 : 0;
    assertEquals(before.phase() == Phase.JOINING, !actions.isEmpty() && actions.get(0) instanceof CancelJoinRetries<Integer>);
    Set<Integer> probed = new HashSet<>();
    for (Action<Integer> action : actions.subList(offset, actions.size() - 1)) {
      SendProbe<Integer> probe = (SendProbe<Integer>) action;
      assertFalse(probe.isReply());
      assertTrue(probed.add(probe.member()), "probed twice: " + probe.member());
    }
    assertEquals(new HashSet<>(view.window()), probed, "the whole window is asked, once each");
    assertTrue(actions.get(actions.size() - 1) instanceof EnsureRetryTimer<Integer>);
  }

  @Property
  void aStallFollowedByProbingAsksTheWholeWindowAgain(@ForAll("stepLists") List<Step> history, @ForAll("views") LeafSetView<Integer> view) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    machine.handle(new StallDetected<>());

    machine.handle(new ProbingRequested<>(view));

    assertEquals(Phase.PROBING_LEAF_SET, machine.phase());
    assertEquals(new HashSet<>(view.window()), machine.unanswered(view));
  }

  @Property
  void aStallBeforeAnAnswerWasAcceptedChangesNothing(@ForAll("historiesBeforeAnAnswerWasAccepted") List<Step> history) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    Phase before = machine.phase();
    assertTrue(before == Phase.IDLE || before == Phase.JOINING, "the history was meant to end before an answer was accepted: " + before);
    Snapshot snapshot = Snapshot.of(machine);

    List<Action<Integer>> actions = machine.handle(new StallDetected<>());

    assertEquals(List.of(), actions, "the join goes on, there is no leaf set to probe and no readiness to take back");
    assertEquals(snapshot, Snapshot.of(machine));
  }

  @Property
  void aRetryThatSeesAReadyNodeEndsTheProbing(@ForAll("historiesEndingInProbing") List<Step> history, @ForAll("views") LeafSetView<Integer> view) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    assertTrue(machine.isProbing(), "the history was meant to end in probing");

    machine.handle(new RetryDue<>(view, () -> true));

    assertFalse(machine.isProbing());
    assertEquals(Phase.READY, machine.phase());
  }

  @Property
  void theLastAnswerEndsTheProbingOfANodeThatIsReadyAlready(@ForAll("nonEmptyViews") LeafSetView<Integer> generated) {
    LeafSetView<Integer> view = new LeafSetView<>(generated.window(), true, generated.hasFullWindow(), generated.leftEdge(), generated.rightEdge());
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    machine.handle(new JoinInitiated<>(true));
    machine.handle(new ProbingRequested<>(view));
    List<Action<Integer>> actions = List.of();
    for (Integer member : new HashSet<>(view.window())) {
      actions = machine.handle(new ProbeAnswered<>(member, view, () -> true));
    }

    assertFalse(machine.isProbing());
    assertEquals(Phase.READY, machine.phase());
    assertTrue(actions.stream().noneMatch(action -> action instanceof HandOverReadiness<Integer>), "a ready node is not handed over");
    assertTrue(actions.isEmpty() || actions.stream().anyMatch(action -> action instanceof CancelRetryTimer<Integer>));
  }

  @Property
  void theJoinAttemptCountsRequestsOnlyWhileJoining(@ForAll("stepLists") List<Step> steps) {
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    for (Step step : steps) {
      Snapshot before = Snapshot.of(machine);
      machine.handle(step.event());
      int expected;
      if (step.event() instanceof JoinInitiated<Integer> initiated && initiated.hasBootstrap()) {
        expected = 0;
      } else if (step.event() instanceof JoinRequestDue<Integer> due && due.hasTarget() && before.phase() == Phase.JOINING) {
        expected = before.joinAttempt() + 1;
      } else {
        expected = before.joinAttempt();
      }
      assertEquals(expected, machine.joinAttempt(), "after " + step.event());
    }
  }

  @Property
  void thePhaseChangesOnlyAsTheDiagramSays(@ForAll("stepLists") List<Step> steps) {
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    for (Step step : steps) {
      Phase before = machine.phase();
      List<Action<Integer>> actions = machine.handle(step.event());
      Phase after = machine.phase();
      if (before == after) {
        continue;
      }
      Event<Integer> event = step.event();
      if (before == Phase.JOINING) {
        assertTrue(event instanceof ProbingRequested<Integer> || event instanceof JoinInitiated<Integer>, "left JOINING through " + event);
      }
      if (after == Phase.JOINING) {
        assertTrue(event instanceof JoinInitiated<Integer> initiated && initiated.hasBootstrap(), "entered JOINING through " + event);
      }
      if (after == Phase.PROBING_LEAF_SET) {
        assertTrue(event instanceof ProbingRequested<Integer>, "entered PROBING through " + event);
      }
      if (after == Phase.READY) {
        boolean isHandover = actions.stream().anyMatch(action -> action instanceof HandOverReadiness<Integer>);
        boolean isNodeReady = event instanceof NodeReadyChanged<Integer> changed && changed.isReady();
        boolean hasSeenReadyNode = before == Phase.PROBING_LEAF_SET && step.isNodeReady() != null && step.isNodeReady().answer;
        assertTrue(isHandover || isNodeReady || hasSeenReadyNode, "entered READY through " + event);
      }
      if (after == Phase.NOT_READY) {
        assertTrue(event instanceof StallDetected<Integer> || (event instanceof NodeReadyChanged<Integer> changed && !changed.isReady()), "entered NOT_READY through " + event);
      }
    }
  }

  @Property
  void aRetryAsksTheMembersThatDidNotAnswerOrStopsWhenTheNodeIsReady(
      @ForAll("stepLists") List<Step> history, @ForAll("views") LeafSetView<Integer> view, @ForAll boolean isNodeReady) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    Set<Integer> unanswered = machine.unanswered(view);
    boolean isProbing = machine.isProbing();

    List<Action<Integer>> actions = machine.handle(new RetryDue<>(view, () -> isNodeReady));

    if (isNodeReady) {
      assertEquals(1, actions.size());
      assertEquals("CancelRetryTimer", actions.get(0).getClass().getSimpleName());
    } else {
      Set<Integer> asked = new HashSet<>();
      actions.forEach(action -> asked.add(((SendProbe<Integer>) action).member()));
      assertEquals(isProbing ? unanswered : Set.of(), asked);
    }
  }

  @Property
  void aNewMemberIsAskedOnlyWhileProbingAndWhenItDidNotAnswer(
      @ForAll("stepLists") List<Step> history, @ForAll int memberSeed, @ForAll boolean isNodeReady) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    int member = Math.floorMod(memberSeed, MEMBER_COUNT);
    boolean isExpected = machine.isProbing() && !isNodeReady && !machine.hasAnswered(member);

    List<Action<Integer>> actions = machine.handle(new LeafSetMemberAdded<>(member, () -> isNodeReady));

    assertEquals(isExpected ? List.of(new SendProbe<>(member, false)) : List.of(), actions);
  }

  @Property
  void theReadyFlagOfTheNodeMovesOnlyTheFinishedPhases(@ForAll("stepLists") List<Step> history, @ForAll boolean isReady) {
    JoinStateMachine<Integer> machine = machineAfter(history);
    Phase before = machine.phase();

    List<Action<Integer>> actions = machine.handle(new NodeReadyChanged<>(isReady));

    assertEquals(List.of(), actions);
    Phase expected = before;
    if (isReady && (before == Phase.IDLE || before == Phase.NOT_READY)) {
      expected = Phase.READY;
    } else if (!isReady && before == Phase.READY) {
      expected = Phase.NOT_READY;
    }
    assertEquals(expected, machine.phase());
  }

  @Property
  void aCompleteLeafSetHandsOverAtTheLastAnswerAndNotBefore(@ForAll("views") LeafSetView<Integer> generated, @ForAll("answerOrders") List<Integer> shuffle) {
    LeafSetView<Integer> view = new LeafSetView<>(generated.window(), true, generated.hasFullWindow(), generated.leftEdge(), generated.rightEdge());
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    machine.handle(new JoinInitiated<>(true));
    machine.handle(new ProbingRequested<>(view));
    List<Integer> members = new ArrayList<>(new HashSet<>(view.window()));
    members.sort((first, second) -> Integer.compare(shuffle.get(first), shuffle.get(second)));

    for (int i = 0; i < members.size(); i++) {
      List<Action<Integer>> actions = machine.handle(new ProbeAnswered<>(members.get(i), view, () -> false));
      boolean isLast = i == members.size() - 1;
      assertEquals(isLast, actions.stream().anyMatch(action -> action instanceof HandOverReadiness<Integer>), "after " + (i + 1) + " of " + members.size() + " answers");
      assertEquals(isLast ? Phase.READY : Phase.PROBING_LEAF_SET, machine.phase());
    }
  }

  @Provide
  Arbitrary<List<Integer>> answerOrders() {
    return Arbitraries.integers().between(0, 1000).list().ofSize(MEMBER_COUNT);
  }

  @Property
  void aProbeAnswerWithoutProbingIsRememberedAndDecidesNothing(@ForAll("views") LeafSetView<Integer> view, @ForAll int memberSeed) {
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    int member = Math.floorMod(memberSeed, MEMBER_COUNT);

    List<Action<Integer>> actions = machine.handle(new ProbeAnswered<>(member, view, () -> false));

    assertEquals(List.of(), actions);
    assertTrue(machine.hasAnswered(member));
    assertEquals(Phase.IDLE, machine.phase());
  }

  @Property
  void answersAreBoundedWhileNotProbing(@ForAll("views") LeafSetView<Integer> view) {
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();

    for (int member = 0; member < 3 * JoinStateMachine.MAX_ANSWERS_REMEMBERED_OUTSIDE_PROBING; member++) {
      machine.handle(new ProbeAnswered<>(member, view, () -> false));
    }

    assertEquals(JoinStateMachine.MAX_ANSWERS_REMEMBERED_OUTSIDE_PROBING, machine.answeredMembers().size());
  }

  private static JoinStateMachine<Integer> machineAfter(List<Step> history) {
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    for (Step step : history) {
      machine.handle(step.event());
    }
    return machine;
  }

  private static LeafSetView<Integer> viewOf(Event<Integer> event) {
    return switch (event) {
      case ProbeAnswered<Integer> answer -> answer.leafSet();
      case LeafSetMemberLost<Integer> lost -> lost.leafSet();
      case MemberDeclaredFaulty<Integer> faulty -> faulty.leafSet();
      default -> throw new AssertionError("no event that hands the readiness over: " + event);
    };
  }

  @Property
  void everyActionListIsOrderedLikeTheProtocolCarriesItOut(@ForAll("stepLists") List<Step> steps) {
    // an action list is never empty-handed about timers: the retry timer is started last and stopped with the handover
    JoinStateMachine<Integer> machine = new JoinStateMachine<>();
    for (Step step : steps) {
      List<Action<Integer>> actions = new ArrayList<>(machine.handle(step.event()));
      int ensureIndex = indexOf(actions, EnsureRetryTimer.class);
      if (ensureIndex >= 0) {
        assertEquals(actions.size() - 1, ensureIndex, "the retry timer is the last action of the start of probing");
      }
      int handOverIndex = indexOf(actions, HandOverReadiness.class);
      if (handOverIndex >= 0) {
        assertEquals("CancelRetryTimer", actions.get(handOverIndex + 1).getClass().getSimpleName());
      }
    }
  }

  private static int indexOf(List<Action<Integer>> actions, Class<?> type) {
    for (int i = 0; i < actions.size(); i++) {
      if (type.isInstance(actions.get(i))) {
        return i;
      }
    }
    return -1;
  }
}
