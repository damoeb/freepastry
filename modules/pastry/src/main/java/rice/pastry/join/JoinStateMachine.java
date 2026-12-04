package rice.pastry.join;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BooleanSupplier;

/**
 * The join of a node as a state machine: events in, actions out. It does no I/O, starts no timer and holds no node;
 * a handle is a value of the type {@code H} that has {@code equals} and {@code hashCode}. The
 * {@link rice.pastry.standard.ConsistentJoinProtocol} feeds it what happens on the selector thread and carries out
 * the actions it returns, so every decision of the join is made here, and can be tested without a ring.
 *
 * <pre>
 *            JoinInitiated(bootstrap)          ProbingRequested             HandOverReadiness
 *   IDLE ──────────────────────────► JOINING ─────────────────► PROBING_LEAF_SET ───────────────► READY
 *     │                                                              ▲                              ⇅  NodeReadyChanged
 *     └─ JoinInitiated(no bootstrap): SetNodeReady                   │ StallDetected + ProbingRequested   NOT_READY
 * </pre>
 *
 * <ul>
 *   <li>{@link Phase#JOINING}: the join request is retransmitted, {@link #joinAttempt()} counts the requests sent.
 *       The first accepted answer that is usable ends it ({@link ProbingRequested}).
 *   <li>{@link Phase#PROBING_LEAF_SET}: every member of the leaf set is asked, an answer is remembered, and the
 *       readiness is handed over when the last member answered.
 *   <li>{@link Phase#READY} and {@link Phase#NOT_READY} mirror the ready flag of the node once the join is done: the
 *       lease protocol moves the node between them, the join protocol does not probe again for that.
 * </ul>
 *
 * Where the node's ready flag decides, the event carries a {@link BooleanSupplier} that the machine asks only when it
 * needs the answer (and at most once per event): the node computes it on demand, and asking can have effects of its
 * own. Used on the selector thread only, like the protocol that drives it.
 *
 * @param <H> the handle of a node
 */
public final class JoinStateMachine<H> {

  /** Where the join is. */
  public enum Phase {
    /** Nothing started, or the join protocol is done and the node is not heard of since. */
    IDLE,
    /** The join request is sent to a bootstrap node again and again until an answer is accepted. */
    JOINING,
    /** The leaf set is asked, and the machine waits for every member to answer. */
    PROBING_LEAF_SET,
    /** The join is done and the node is ready. */
    READY,
    /** The join is done and the node is not ready (a lease lapsed, or the readiness was taken back). */
    NOT_READY
  }

  /** The most answers the machine keeps while it is not probing the leaf set. */
  public static final int MAX_ANSWERS_REMEMBERED_OUTSIDE_PROBING = 64;

  /** The most members of each half of the leaf set that must answer before the node goes ready. */
  public static final int MAX_NUM_TO_HEAR_FROM = 8;

  /**
   * The leaf set at the moment of an event, as the data the machine needs.
   *
   * @param window the members to hear from, in leaf set index order from the farthest counter-clockwise to the
   *        farthest clockwise (without the local node); a handle is in it twice if both halves hold it
   * @param isComplete whether the leaf set is full or overlaps itself
   * @param hasFullWindow whether both halves of the window are at their maximum
   * @param leftEdge the farthest counter-clockwise member while the leaf set is not full on that side, or null
   * @param rightEdge as {@code leftEdge}, clockwise, or null
   */
  public record LeafSetView<H>(List<H> window, boolean isComplete, boolean hasFullWindow, H leftEdge, H rightEdge) {
    public LeafSetView {
      window = List.copyOf(window);
    }
  }

  /** What happens to the join. */
  public sealed interface Event<H> {}

  /** The node was told to join. Without a bootstrap node there is nothing to join: the node is ready. */
  public record JoinInitiated<H>(boolean hasBootstrap) implements Event<H> {}

  /** The timer of the join request fired. {@code hasTarget} is false if every bootstrap node is faulty. */
  public record JoinRequestDue<H>(boolean hasTarget) implements Event<H> {}

  /**
   * An answer to the join request arrived: a join request that was accepted. The machine only decides whether it is
   * taken; it changes no state, {@link ProbingRequested} does once the answer was adopted.
   */
  public record AcceptedAnswerReceived<H>(BooleanSupplier isNodeReady, BooleanSupplier isSenderAuthenticated) implements Event<H> {}

  /** The answer was adopted (or the selector stalled): probe the leaf set. A no-op while probing. */
  public record ProbingRequested<H>(LeafSetView<H> leafSet) implements Event<H> {}

  /**
   * The selector stalled for so long that other nodes may call this node faulty: the readiness is taken back and the
   * leaf set is probed again. Before an answer was accepted ({@link Phase#IDLE}, {@link Phase#JOINING}) there is
   * neither a readiness to take back nor a leaf set to probe, and the join goes on as it was.
   */
  public record StallDetected<H>() implements Event<H> {}

  /** The member answered a probe (or probed us). */
  public record ProbeAnswered<H>(H member, LeafSetView<H> leafSet, BooleanSupplier isNodeReady) implements Event<H> {}

  /** The member was added to the leaf set, or is alive again: ask it, if probing and it did not answer yet. */
  public record ProbeWanted<H>(H member) implements Event<H> {}

  /** A member was added to the leaf set. */
  public record LeafSetMemberAdded<H>(H member, BooleanSupplier isNodeReady) implements Event<H> {}

  /** A member left the leaf set: look again whether everybody answered, unless the node is ready. */
  public record LeafSetMemberLost<H>(LeafSetView<H> leafSet, BooleanSupplier isNodeReady) implements Event<H> {}

  /** A member was declared faulty: look again whether everybody answered. */
  public record MemberDeclaredFaulty<H>(LeafSetView<H> leafSet, BooleanSupplier isNodeReady) implements Event<H> {}

  /** The retry timer fired. */
  public record RetryDue<H>(LeafSetView<H> leafSet, BooleanSupplier isNodeReady) implements Event<H> {}

  /** The ready flag of the node changed. */
  public record NodeReadyChanged<H>(boolean isReady) implements Event<H> {}

  /** What the protocol has to do. */
  public sealed interface Action<H> {}

  /** Make the node ready without a join. */
  public record SetNodeReady<H>() implements Action<H> {}

  /** Retransmit the join request with exponential backoff. */
  public record StartJoinRetries<H>() implements Action<H> {}

  /** Stop retransmitting the join request. */
  public record CancelJoinRetries<H>() implements Action<H> {}

  /** Send the join request to the next bootstrap node. */
  public record SendJoinRequest<H>() implements Action<H> {}

  /** Report that the join failed: every bootstrap node is faulty. */
  public record FailJoin<H>() implements Action<H> {}

  /** Complete the join with the accepted answer: adopt its leaf set and routing table rows. */
  public record AdoptAnswer<H>() implements Action<H> {}

  /** The answer is dropped: this node is not joining (any more). */
  public record IgnoreAnswerNotJoining<H>() implements Action<H> {}

  /** The answer is dropped: its sender is not authenticated. */
  public record IgnoreAnswerUnauthenticated<H>() implements Action<H> {}

  /** Send a consistent join message to the member; a reply answers a request of the member. */
  public record SendProbe<H>(H member, boolean isReply) implements Action<H> {}

  /** Make sure the timer that asks the members that did not answer is running. */
  public record EnsureRetryTimer<H>() implements Action<H> {}

  /** Stop the retry timer. */
  public record CancelRetryTimer<H>() implements Action<H> {}

  /** Every member answered: let the ready strategy decide when the node is ready. */
  public record HandOverReadiness<H>() implements Action<H> {}

  /** Take the readiness back from the ready strategy, to start the join protocol's probing again. */
  public record RecoverReadyStrategy<H>() implements Action<H> {}

  /** Ask the leaf set again, as {@link ProbingRequested} with the current leaf set does. */
  public record ProbeLeafSetAgain<H>() implements Action<H> {}

  private Phase phase = Phase.IDLE;
  private int joinAttempt = 0;
  private final Set<H> answered = new HashSet<>();

  public Phase phase() {
    return phase;
  }

  /** @return how many join requests were sent in the current join */
  public int joinAttempt() {
    return joinAttempt;
  }

  public boolean isProbing() {
    return phase == Phase.PROBING_LEAF_SET;
  }

  public boolean isJoining() {
    return phase == Phase.JOINING;
  }

  public boolean hasAnswered(H member) {
    return answered.contains(member);
  }

  /**
   * @return the members of the window that did not answer, in the iteration order of a {@link HashSet} that was filled
   *         in window order
   */
  public Set<H> unanswered(LeafSetView<H> leafSet) {
    Set<H> result = new HashSet<>();
    for (H member : leafSet.window()) {
      if (!answered.contains(member)) {
        result.add(member);
      }
    }
    return result;
  }

  /** @return the actions to carry out, in order; the state is already the one after the event */
  public List<Action<H>> handle(Event<H> event) {
    List<Action<H>> actions = new ArrayList<>();
    switch (event) {
      case JoinInitiated<H> initiated -> onJoinInitiated(initiated, actions);
      case JoinRequestDue<H> due -> onJoinRequestDue(due, actions);
      case AcceptedAnswerReceived<H> received -> onAcceptedAnswer(received, actions);
      case ProbingRequested<H> requested -> onProbingRequested(requested, actions);
      case StallDetected<H> _ -> onStallDetected(actions);
      case ProbeAnswered<H> answer -> onProbeAnswered(answer, actions);
      case ProbeWanted<H> wanted -> onProbeWanted(wanted, actions);
      case LeafSetMemberAdded<H> added -> onMemberAdded(added, actions);
      case LeafSetMemberLost<H> lost -> {
        if (lost.isNodeReady().getAsBoolean()) {
          endProbingOfReadyNode(actions);
        } else {
          evaluateProbing(lost.leafSet(), lost.isNodeReady(), actions);
        }
      }
      case MemberDeclaredFaulty<H> faulty -> evaluateProbing(faulty.leafSet(), faulty.isNodeReady(), actions);
      case RetryDue<H> due -> onRetryDue(due, actions);
      case NodeReadyChanged<H> changed -> onNodeReadyChanged(changed);
    }
    return actions;
  }

  private void onJoinInitiated(JoinInitiated<H> initiated, List<Action<H>> actions) {
    if (!initiated.hasBootstrap()) {
      actions.add(new SetNodeReady<>());
      return;
    }
    phase = Phase.JOINING;
    joinAttempt = 0;
    actions.add(new StartJoinRetries<>());
  }

  private void onJoinRequestDue(JoinRequestDue<H> due, List<Action<H>> actions) {
    if (!due.hasTarget()) {
      actions.add(new FailJoin<>());
      return;
    }
    if (phase == Phase.JOINING) {
      joinAttempt++;
    }
    actions.add(new SendJoinRequest<>());
  }

  private void onAcceptedAnswer(AcceptedAnswerReceived<H> received, List<Action<H>> actions) {
    // a late answer to a retransmitted request, or a forged one: completing the join again would let any peer push
    // its leaf set and routing table rows into a node that is not joining
    if (phase != Phase.JOINING || received.isNodeReady().getAsBoolean()) {
      actions.add(new IgnoreAnswerNotJoining<>());
    } else if (!received.isSenderAuthenticated().getAsBoolean()) {
      actions.add(new IgnoreAnswerUnauthenticated<>());
    } else {
      actions.add(new AdoptAnswer<>());
    }
  }

  private void onProbingRequested(ProbingRequested<H> requested, List<Action<H>> actions) {
    if (phase == Phase.JOINING) {
      actions.add(new CancelJoinRetries<>());
    }
    if (phase == Phase.PROBING_LEAF_SET) {
      return;
    }
    phase = Phase.PROBING_LEAF_SET;
    answered.clear();
    for (H member : unanswered(requested.leafSet())) {
      actions.add(new SendProbe<>(member, false));
    }
    actions.add(new EnsureRetryTimer<>());
  }

  private void onStallDetected(List<Action<H>> actions) {
    // a node that is still joining has handed no readiness over and has no leaf set: its join retries must go on,
    // or it never joins
    if (phase == Phase.IDLE || phase == Phase.JOINING) {
      return;
    }
    if (phase == Phase.PROBING_LEAF_SET) {
      phase = Phase.NOT_READY;
    }
    actions.add(new RecoverReadyStrategy<>());
    actions.add(new ProbeLeafSetAgain<>());
  }

  private void onProbeAnswered(ProbeAnswered<H> answer, List<Action<H>> actions) {
    // Outside the probing nobody reads the answers (the next probing starts with none), so a peer that names many
    // senders cannot make the node remember them all. Before, a timer dropped an answer after five minutes.
    if (phase == Phase.PROBING_LEAF_SET || answered.size() < MAX_ANSWERS_REMEMBERED_OUTSIDE_PROBING) {
      answered.add(answer.member());
    }
    if (phase == Phase.PROBING_LEAF_SET) {
      evaluateProbing(answer.leafSet(), answer.isNodeReady(), actions);
    }
  }

  private void onProbeWanted(ProbeWanted<H> wanted, List<Action<H>> actions) {
    if (phase == Phase.PROBING_LEAF_SET) {
      actions.add(new SendProbe<>(wanted.member(), false));
    }
  }

  private void onMemberAdded(LeafSetMemberAdded<H> added, List<Action<H>> actions) {
    if (added.isNodeReady().getAsBoolean()) {
      return;
    }
    if (!answered.contains(added.member()) && phase == Phase.PROBING_LEAF_SET) {
      actions.add(new SendProbe<>(added.member(), false));
    }
  }

  private void onRetryDue(RetryDue<H> due, List<Action<H>> actions) {
    if (due.isNodeReady().getAsBoolean()) {
      actions.add(new CancelRetryTimer<>());
      if (phase == Phase.PROBING_LEAF_SET) {
        phase = Phase.READY;
      }
      return;
    }
    if (phase == Phase.PROBING_LEAF_SET) {
      for (H member : unanswered(due.leafSet())) {
        actions.add(new SendProbe<>(member, false));
      }
    }
  }

  private void onNodeReadyChanged(NodeReadyChanged<H> changed) {
    if (changed.isReady() && (phase == Phase.IDLE || phase == Phase.NOT_READY)) {
      phase = Phase.READY;
    } else if (!changed.isReady() && phase == Phase.READY) {
      phase = Phase.NOT_READY;
    }
  }

  /**
   * A node that is ready (by the default strategy, or because the lease protocol says so) has nothing left to wait
   * for: the probing ends, and with it the retry timer. Nothing is handed over, the readiness is not ours.
   */
  private void endProbingOfReadyNode(List<Action<H>> actions) {
    if (phase == Phase.PROBING_LEAF_SET) {
      phase = Phase.READY;
      actions.add(new CancelRetryTimer<>());
    }
  }

  /**
   * Whether every member of the window answered, and if so whether the readiness is handed over; while the leaf set
   * is not complete, the members at its edges are asked for what they know.
   */
  private void evaluateProbing(LeafSetView<H> leafSet, BooleanSupplier isNodeReady, List<Action<H>> actions) {
    if (leafSet.isComplete() || leafSet.hasFullWindow()) {
      if (!unanswered(leafSet).isEmpty()) {
        return;
      }
      if (isNodeReady.getAsBoolean()) {
        endProbingOfReadyNode(actions);
        return;
      }
      actions.add(new HandOverReadiness<>());
      actions.add(new CancelRetryTimer<>());
      if (phase != Phase.JOINING) {
        phase = Phase.READY;
      }
    } else {
      if (leafSet.leftEdge() != null) {
        actions.add(new SendProbe<>(leafSet.leftEdge(), true));
      }
      if (leafSet.rightEdge() != null) {
        actions.add(new SendProbe<>(leafSet.rightEdge(), true));
      }
    }
  }

  @Override
  public String toString() {
    return "JoinStateMachine{" + phase + ", attempt " + joinAttempt + ", answered " + answered.size() + "}";
  }

  /** @return the state, for tests and logs: the phase, the attempt and the members that answered */
  public Set<H> answeredMembers() {
    return Set.copyOf(answered);
  }
}
