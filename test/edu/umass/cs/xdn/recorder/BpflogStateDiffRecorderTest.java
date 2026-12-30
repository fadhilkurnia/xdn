package edu.umass.cs.xdn.recorder;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Random;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Runs the recorder with the real capturer. Loading BPF programs needs root and a kernel with BTF,
 * so the tests are skipped elsewhere.
 */
public class BpflogStateDiffRecorderTest {

  private static final String SERVICE = "bpflogrecordertest";

  private BpflogStateDiffRecorder primary;
  private BpflogStateDiffRecorder backup;
  private Path primaryDir;
  private Path backupDir;

  @BeforeEach
  public void setUp() {
    assumeTrue("root".equals(System.getProperty("user.name")), "needs root");
    assumeTrue(Files.exists(Path.of("/sys/kernel/btf/vmlinux")), "needs BTF");
    assumeTrue(Files.exists(Path.of("/usr/local/bin/bpflog")), "needs bpflog");
    primary = new BpflogStateDiffRecorder("bpflogtest0");
    backup = new BpflogStateDiffRecorder("bpflogtest1");
    primaryDir = Path.of(primary.getTargetDirectory(SERVICE, 0));
    backupDir = Path.of(backup.getTargetDirectory(SERVICE, 0));
    primary.preInitialization(SERVICE, 0);
    backup.preInitialization(SERVICE, 0);
  }

  @AfterEach
  public void tearDown() {
    if (primary != null) {
      primary.removeServiceRecorder(SERVICE, 0);
      backup.removeServiceRecorder(SERVICE, 0);
    }
  }

  private static byte[] randomBytes(int size) {
    byte[] bytes = new byte[size];
    new Random(size).nextBytes(bytes);
    return bytes;
  }

  private void replicate() {
    byte[] diff = primary.captureStateDiff(SERVICE, 0);
    assertTrue(diff.length > 0);
    backup.applyStateDiff(SERVICE, 0, diff);
  }

  @Test
  public void testChangesReachTheBackup() throws Exception {
    assertEquals(0, primary.captureStateDiff(SERVICE, 0).length);
    byte[] small = randomBytes(4096);
    Files.write(primaryDir.resolve("f"), small);
    replicate();
    assertArrayEquals(small, Files.readAllBytes(backupDir.resolve("f")));

    // Large enough for the reads that time out.
    byte[] large = randomBytes(5 << 20);
    Files.write(primaryDir.resolve("f"), large);
    replicate();
    assertArrayEquals(large, Files.readAllBytes(backupDir.resolve("f")));
  }

  @Test
  public void testStateDiffIsCompressed() throws Exception {
    byte[] page = new byte[64 << 10];
    Arrays.fill(page, (byte) 'x');
    Files.write(primaryDir.resolve("f"), page);
    byte[] diff = primary.captureStateDiff(SERVICE, 0);
    assertTrue(diff.length > 0 && diff.length < page.length / 10, "size " + diff.length);
    backup.applyStateDiff(SERVICE, 0, diff);
    assertArrayEquals(page, Files.readAllBytes(backupDir.resolve("f")));
  }

  @Test
  public void testSyncedMappedFileReachesTheBackup() throws Exception {
    byte[] page = randomBytes(4096);
    Files.write(primaryDir.resolve("f"), new byte[4096]);
    replicate();
    try (FileChannel file =
        FileChannel.open(
            primaryDir.resolve("f"), StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      MappedByteBuffer mapped = file.map(FileChannel.MapMode.READ_WRITE, 0, page.length);
      mapped.put(page);
      mapped.force();
      replicate();
    }
    assertArrayEquals(page, Files.readAllBytes(backupDir.resolve("f")));
  }

  @Test
  public void testInitializationIsNotCaptured() throws Exception {
    Files.write(primaryDir.resolve("init"), randomBytes(4096));
    primary.postInitialization(SERVICE, 0);
    assertEquals(0, primary.captureStateDiff(SERVICE, 0).length);
  }

  @Test
  public void testDeadCapturerFailsTheCapture() throws Exception {
    ProcessHandle capturer =
        ProcessHandle.current()
            .children()
            .filter(p -> p.info().commandLine().orElse("").contains("bpflogtest0"))
            .findFirst()
            .orElseThrow();
    Files.write(primaryDir.resolve("f"), randomBytes(100));
    capturer.destroyForcibly();
    capturer.onExit().get();
    assertThrows(RuntimeException.class, () -> primary.captureStateDiff(SERVICE, 0));
    // It must not recover quietly either, because the changes are lost.
    assertThrows(RuntimeException.class, () -> primary.captureStateDiff(SERVICE, 0));
  }

  @Test
  public void testUnknownServiceFailsTheCapture() {
    assertThrows(RuntimeException.class, () -> primary.captureStateDiff("nosuchservice", 0));
  }
}
