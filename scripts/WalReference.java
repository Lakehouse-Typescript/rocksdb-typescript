import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.rocksdb.*;
import static java.nio.charset.StandardCharsets.UTF_8;

class WalReference {
  static final int COUNT = 5000;
  static final byte[] FAMILY = "labels-東京".getBytes(UTF_8);
  static final byte[] EMPTY = new byte[0];
  static final byte[] BINARY = {0, (byte) 255};

  static byte[] key(int i) {
    return ByteBuffer.allocate(4).putInt(i).array();
  }

  static void check(boolean ok, String message) {
    if (!ok) throw new AssertionError(message);
  }

  static void verify(Path root, boolean readOnly, boolean updated) throws Exception {
    Path path = root.resolve("export");
    try (DBOptions options = new DBOptions().setWalRecoveryMode(WALRecoveryMode.AbsoluteConsistency);
         ColumnFamilyOptions familyOptions = new ColumnFamilyOptions()) {
      var descriptors = List.of(
          new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
          new ColumnFamilyDescriptor(FAMILY, familyOptions),
          new ColumnFamilyDescriptor("empty".getBytes(UTF_8), familyOptions));
      var handles = new ArrayList<ColumnFamilyHandle>();
      try (RocksDB db = readOnly
          ? RocksDB.openReadOnly(options, path.toString(), descriptors, handles)
          : RocksDB.open(options, path.toString(), descriptors, handles)) {
        try {
          var labels = handles.get(1);
          check(labels.getID() == 321 && handles.get(2).getID() == 512, "Column family IDs");
          check(db.getLatestSequenceNumber() == COUNT + 2 + (updated ? 4 : 0), "Sequence");
          check(Arrays.equals(db.get(EMPTY), updated ? null : EMPTY), "Empty key");
          check(Arrays.equals(db.get(labels, BINARY), updated ? null : new byte[100000]), "Binary key");
          check(db.get(handles.get(2), BINARY) == null, "Empty family");
          for (int i = 0; i < COUNT; i++) {
            check(Arrays.equals(db.get(key(i)), key(COUNT - i)), "Key " + i);
          }
          if (updated) {
            check(Arrays.equals(db.get(BINARY), new byte[90000]), "Native default put");
            check(Arrays.equals(db.get(labels, EMPTY), BINARY), "Native family put");
            db.verifyChecksum();
          } else if (!readOnly) {
            try (WriteBatch batch = new WriteBatch(); WriteOptions write = new WriteOptions();
                 FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
              batch.put(BINARY, new byte[90000]);
              batch.delete(EMPTY);
              batch.put(labels, EMPTY, BINARY);
              batch.delete(labels, BINARY);
              db.write(write, batch);
              db.flushWal(true);
              try (var files = Files.list(path)) {
                var wal = files.filter(f -> f.toString().endsWith(".log")).max(Path::compareTo).orElseThrow();
                Files.copy(wal, root.resolve("native.log"));
              }
              db.flush(flush, handles);
            }
          }
        } finally {
          handles.forEach(ColumnFamilyHandle::close);
        }
      }
    }
  }

  public static void main(String[] args) throws Exception {
    RocksDB.loadLibrary();
    Path root = Path.of(args[0]);
    try (RocksDB empty = RocksDB.openReadOnly(root.resolve("empty").toString())) {
      check(empty.getLatestSequenceNumber() == 0, "Empty database");
    }
    verify(root, true, false);
    verify(root, false, false);
    verify(root, true, true);
  }
}
