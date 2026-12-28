import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import org.rocksdb.*;
import static java.nio.charset.StandardCharsets.UTF_8;

class OperationsReference {
  static byte[] decode(String value) {
    return Base64.getDecoder().decode(value);
  }

  static String encode(byte[] value) {
    return value == null ? "!" : Base64.getEncoder().encodeToString(value);
  }

  static String query(RocksDB db, ColumnFamilyHandle family, Snapshot snapshot, String[] fields)
      throws RocksDBException {
    String op = fields[0];
    boolean bounded = op.equals("range") || op.equals("reverseRange");
    try (Slice lo = bounded ? new Slice(decode(fields[3])) : null;
         Slice hi = bounded ? new Slice(decode(fields[4])) : null;
         ReadOptions options = new ReadOptions()) {
      if (fields[2].equals("1")) options.setSnapshot(snapshot);
      if (bounded) options.setIterateLowerBound(lo).setIterateUpperBound(hi);
      if (op.equals("get")) return encode(db.get(family, options, decode(fields[3])));
      try (RocksIterator it = db.newIterator(family, options)) {
        boolean backward = op.startsWith("reverse");
        switch (op) {
          case "seek": it.seek(decode(fields[3])); break;
          case "seekForPrev": it.seekForPrev(decode(fields[3])); break;
          case "scan": case "range": it.seekToFirst(); break;
          case "reverse": case "reverseRange": it.seekToLast(); break;
          default: throw new IllegalArgumentException(op);
        }
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (it.isValid()) {
          out.append(encode(it.key())).append(':').append(encode(it.value())).append(',');
          if (op.startsWith("seek")) {
            String moves = fields[4];
            if (pos == moves.length()) break;
            backward = moves.charAt(pos++) == '-';
          }
          if (backward) it.prev(); else it.next();
        }
        it.status();
        return out.toString();
      }
    }
  }

  static boolean run(String path, BufferedReader input) throws Exception {
    var handles = new ArrayList<ColumnFamilyHandle>();
    try (DBOptions opts = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
         ColumnFamilyOptions cf = new ColumnFamilyOptions();
         WriteOptions wo = new WriteOptions();
         WriteBatch batch = new WriteBatch();
         FlushOptions flush = new FlushOptions().setWaitForFlush(true);
         RocksDB db = RocksDB.open(opts, path, List.of(
             new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cf),
             new ColumnFamilyDescriptor("colors".getBytes(UTF_8), cf)), handles)) {
      Snapshot snapshot = null;
      try {
        String line;
        while ((line = input.readLine()) != null) {
          String[] fields = line.split("\t", -1);
          ColumnFamilyHandle family = fields.length > 1 ? handles.get(Integer.parseInt(fields[1])) : null;
          switch (fields[0]) {
            case "put": batch.put(family, decode(fields[2]), decode(fields[3])); break;
            case "delete": batch.delete(family, decode(fields[2])); break;
            case "deleteRange": batch.deleteRange(family, decode(fields[2]), decode(fields[3])); break;
            case "write": db.write(wo, batch); batch.clear(); break;
            case "snapshot": snapshot = db.getSnapshot(); break;
            case "release": db.releaseSnapshot(snapshot); snapshot = null; break;
            case "flush": db.flush(flush, handles); break;
            case "compact":
              for (var handle : handles) db.compactRange(handle);
              db.verifyChecksum();
              break;
            case "reopen": return true;
            default: System.out.println(query(db, family, snapshot, fields));
          }
        }
        return false;
      } finally {
        if (snapshot != null) db.releaseSnapshot(snapshot);
        handles.forEach(ColumnFamilyHandle::close);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    RocksDB.loadLibrary();
    var input = new BufferedReader(new InputStreamReader(System.in, UTF_8));
    while (run(args[0], input)) { }
  }
}
