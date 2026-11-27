package rice.environment.random;

import java.security.SecureRandom;

/**
 * A {@link RandomSource} backed by a {@link SecureRandom}, for choices an observer must not predict (the random
 * next hop of hardened routing, design 2a). {@code SimpleRandomSource} wraps {@code java.util.Random}, whose state an
 * observer can recover from a few outputs. Never use it in the simulator: it cannot be seeded for a reproducible run.
 */
public final class SecureRandomSource implements RandomSource {

  private final SecureRandom random;

  public SecureRandomSource() {
    this(new SecureRandom());
  }

  public SecureRandomSource(SecureRandom random) {
    this.random = random;
  }

  @Override
  public boolean nextBoolean() {
    return random.nextBoolean();
  }

  @Override
  public void nextBytes(byte[] bytes) {
    random.nextBytes(bytes);
  }

  @Override
  public double nextDouble() {
    return random.nextDouble();
  }

  @Override
  public float nextFloat() {
    return random.nextFloat();
  }

  @Override
  public int nextInt() {
    return random.nextInt();
  }

  @Override
  public int nextInt(int max) {
    return random.nextInt(max);
  }

  @Override
  public long nextLong() {
    return random.nextLong();
  }
}
