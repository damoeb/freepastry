package rice.pastry.secure;

import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import rice.environment.params.Parameters;
import rice.environment.random.RandomSource;
import rice.p2p.commonapi.Message;
import rice.p2p.commonapi.rawserialization.MessageDeserializer;
import rice.p2p.commonapi.rawserialization.RawMessage;
import rice.p2p.util.rawserialization.SimpleInputBuffer;
import rice.p2p.util.rawserialization.SimpleOutputBuffer;
import rice.pastry.Id;
import rice.pastry.NodeHandle;
import rice.pastry.PastryNode;

/**
 * The signed envelope of one endpoint (design 6): {@link #seal} wraps an application message for a key, {@link #open}
 * checks an envelope at the destination and gives the application message back, or drops it and counts why.
 *
 * <p>Signing runs on the processing thread, with the node's {@link NodeSigner} (the one signing service of secure
 * routing); sealing completes on the selector thread. {@link #open} runs on the selector thread and checks, in this
 * order: the hash of the payload, the signature and the certificate, the {@link ReplayWindow} (so that only an
 * authenticated origin takes memory there), and only then reads the payload.
 *
 * <p>Certificates: the sender includes its certificate in the first envelope to a key and again after
 * {@code pastry_signed_certificate_resend_millis}, since the node that is the root of a key can change; the receiver
 * keeps the certificate of an origin once an envelope with it verified (bounded cache, least recently used first
 * out), and takes an envelope without certificate as signed with the cached one. An envelope that cannot be verified
 * because no certificate is known is dropped and counted as {@link #missingCertificateCount}.
 */
public final class SignedDelivery {

  /** What the destination made of an envelope that it opened. */
  public record Opened(NodeHandle origin, Message message) {}

  private final PastryNode node;
  private final NodeSigner signer;
  private final RandomSource random;
  private final ReplayWindow replayWindow;
  private final int certificateCacheSize;
  private final long certificateResendMillis;
  private final Map<Id, byte[]> certificateByOrigin;
  private final Map<Id, Long> certificateSentMillisByKey;

  private final AtomicLong sealed = new AtomicLong();
  private final AtomicLong opened = new AtomicLong();
  private final AtomicLong badSignature = new AtomicLong();
  private final AtomicLong missingCertificate = new AtomicLong();
  private final AtomicLong duplicate = new AtomicLong();
  private final AtomicLong stale = new AtomicLong();
  private final AtomicLong malformed = new AtomicLong();

  /**
   * @param signer the node's signing service
   * @param random the source of nonces
   * @param replayWindow remembers what was accepted
   */
  public SignedDelivery(PastryNode node, NodeSigner signer, RandomSource random, ReplayWindow replayWindow,
      int certificateCacheSize, long certificateResendMillis) {
    if (certificateCacheSize <= 0) throw new IllegalArgumentException("pastry_signed_certificate_cache_size must be positive");
    this.node = node;
    this.signer = signer;
    this.random = random;
    this.replayWindow = replayWindow;
    this.certificateCacheSize = certificateCacheSize;
    this.certificateResendMillis = certificateResendMillis;
    this.certificateByOrigin = boundedLeastRecentlyUsed(certificateCacheSize);
    this.certificateSentMillisByKey = boundedLeastRecentlyUsed(certificateCacheSize);
  }

  /** @return the envelope of the node's own parameters, with the signer of the node's secure routing */
  public static SignedDelivery of(PastryNode node, NodeSigner signer) {
    Parameters parameters = node.getEnvironment().getParameters();
    return new SignedDelivery(node, signer, node.getEnvironment().getRandomSource(),
        ReplayWindow.fromParameters(parameters), parameters.getInt("pastry_signed_certificate_cache_size"),
        parameters.getLong("pastry_signed_certificate_resend_millis"));
  }

  private static <K, V> Map<K, V> boundedLeastRecentlyUsed(int maxEntries) {
    return new LinkedHashMap<>(16, 0.75f, true) {
      @Override
      protected boolean removeEldestEntry(Map.Entry<K, V> eldest) {
        return size() > maxEntries;
      }
    };
  }

  // ----- sender -----

  /**
   * Wraps {@code message}, to be routed to {@code key}, in an envelope signed in the name of this node.
   *
   * @return completed on the selector thread with the envelope, or the exception of the signature
   */
  public CompletableFuture<SignedEnvelope> seal(Id key, RawMessage message) {
    byte[] payload;
    try {
      SimpleOutputBuffer out = new SimpleOutputBuffer();
      message.serialize(out);
      payload = out.getBytes();
    } catch (IOException | RuntimeException e) {
      return CompletableFuture.failedFuture(e);
    }
    NodeHandle origin = node.getLocalHandle();
    long timestampMillis = node.getEnvironment().getTimeSource().currentTimeMillis();
    long nonce = random.nextLong();
    byte[] payloadHash = SignedEnvelope.hash(payload);
    byte[] signed = SignedEnvelope.signedBytes(origin.getNodeId(), key, message.getType(), timestampMillis, nonce, payloadHash);
    byte[] certificate = shouldIncludeCertificate(key, timestampMillis) ? signer.credentials() : new byte[0];
    return node.process(() -> signer.sign(signed)).thenApply(signature -> {
      sealed.incrementAndGet();
      return new SignedEnvelope(origin, certificate, timestampMillis, nonce, payloadHash, signature, message.getType(),
          message.getPriority(), payload);
    });
  }

  private boolean shouldIncludeCertificate(Id key, long nowMillis) {
    if (signer.credentials().length == 0) return false;
    synchronized (certificateSentMillisByKey) {
      Long sentMillis = certificateSentMillisByKey.get(key);
      if (sentMillis != null && nowMillis - sentMillis < certificateResendMillis && nowMillis >= sentMillis) return false;
      certificateSentMillisByKey.put(key, nowMillis);
      return true;
    }
  }

  // ----- destination -----

  /**
   * Checks an envelope that arrived for {@code key}.
   *
   * @param payloadDeserializer reads the application message of the payload
   * @return the origin and the application message, or null if the envelope was dropped (and counted)
   */
  public @Nullable Opened open(Id key, SignedEnvelope envelope, MessageDeserializer payloadDeserializer) {
    long nowMillis = node.getEnvironment().getTimeSource().currentTimeMillis();
    Id originId = envelope.origin().getNodeId();
    if (!Arrays.equals(SignedEnvelope.hash(envelope.payload()), envelope.payloadHash())) {
      badSignature.incrementAndGet();
      return null;
    }
    byte[] certificate = envelope.certificate();
    boolean hasSentCertificate = certificate.length > 0;
    if (!hasSentCertificate) {
      byte[] cached;
      synchronized (certificateByOrigin) {
        cached = certificateByOrigin.get(originId);
      }
      if (cached != null) certificate = cached;
    }
    boolean isVerified;
    try {
      isVerified = signer.verify(originId, certificate, envelope.signedBytes(key), envelope.signature(), nowMillis);
    } catch (RuntimeException e) {
      isVerified = false;
    }
    if (!isVerified) {
      (certificate.length == 0 && signer.credentials().length > 0 ? missingCertificate : badSignature).incrementAndGet();
      return null;
    }
    if (hasSentCertificate) {
      synchronized (certificateByOrigin) {
        certificateByOrigin.put(originId, certificate);
      }
    }
    switch (replayWindow.check(originId, envelope.nonce(), envelope.timestampMillis(), nowMillis)) {
      case DUPLICATE -> {
        duplicate.incrementAndGet();
        return null;
      }
      case STALE -> {
        stale.incrementAndGet();
        return null;
      }
      case ACCEPTED -> {
        // go on
      }
    }
    try {
      Message message = payloadDeserializer.deserialize(new SimpleInputBuffer(envelope.payload()),
          envelope.payloadType(), envelope.payloadPriority(), envelope.origin());
      if (message == null) {
        malformed.incrementAndGet();
        return null;
      }
      opened.incrementAndGet();
      return new Opened(envelope.origin(), message);
    } catch (IOException | RuntimeException e) {
      malformed.incrementAndGet();
      return null;
    }
  }

  /** @return how many envelopes this endpoint signed */
  public long sealedCount() {
    return sealed.get();
  }

  /** @return how many envelopes were verified and given to the application */
  public long openedCount() {
    return opened.get();
  }

  /** @return how many envelopes were dropped because the payload did not match its hash or the signature was wrong */
  public long badSignatureCount() {
    return badSignature.get();
  }

  /** @return how many envelopes were dropped because they came without certificate and none was cached */
  public long missingCertificateCount() {
    return missingCertificate.get();
  }

  /** @return how many envelopes were dropped as replays within the window */
  public long duplicateCount() {
    return duplicate.get();
  }

  /** @return how many envelopes were dropped for a timestamp outside the window (older or newer) */
  public long staleCount() {
    return stale.get();
  }

  /** @return how many verified envelopes were dropped because their payload could not be read */
  public long malformedCount() {
    return malformed.get();
  }

  /** @return how many envelopes were dropped for any reason */
  public long droppedCount() {
    return badSignature.get() + missingCertificate.get() + duplicate.get() + stale.get() + malformed.get();
  }

  /** @return the replay window of this endpoint */
  public ReplayWindow replayWindow() {
    return replayWindow;
  }

  /** @return how many certificates the receiver cache keeps at most */
  public int certificateCacheSize() {
    return certificateCacheSize;
  }
}
