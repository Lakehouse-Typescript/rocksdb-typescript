import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.rocksdb.*;

class SstReference {
  static final int COUNT = 2048;

  static byte[] key(int i) {
    if (i == 0) return new byte[0];
    return ByteBuffer.allocate(5).put((byte) 0xff).putInt(i).array();
  }

  static byte[] value(int i) {
    byte[] data = new byte[i % 257];
    Arrays.fill(data, (byte) i);
    return data;
  }

  static void write(Path path, BlockBasedTableConfig config, CompressionType compression)
      throws RocksDBException {
    try (Options options = new Options().setCompressionType(compression).setTableFormatConfig(config);
         EnvOptions env = new EnvOptions();
         SstFileWriter writer = new SstFileWriter(env, options)) {
      writer.open(path.toString());
      for (int i = 0; i < COUNT; i++) writer.put(key(i), value(i));
      writer.finish();
    }
  }

  public static void main(String[] args) throws RocksDBException {
    RocksDB.loadLibrary();
    Path dir = Path.of(args[0]);
    write(dir.resolve("default.sst"), new BlockBasedTableConfig(), CompressionType.SNAPPY_COMPRESSION);
    CompressionType[] codecs = {CompressionType.SNAPPY_COMPRESSION, CompressionType.NO_COMPRESSION,
      CompressionType.SNAPPY_COMPRESSION,
      CompressionType.ZLIB_COMPRESSION, CompressionType.LZ4_COMPRESSION,
      CompressionType.LZ4HC_COMPRESSION, CompressionType.ZSTD_COMPRESSION};
    ChecksumType[] sums = {ChecksumType.kCRC32c, ChecksumType.kCRC32c, ChecksumType.kxxHash, ChecksumType.kxxHash64,
      ChecksumType.kXXH3, ChecksumType.kCRC32c, ChecksumType.kXXH3};
    int latest = Math.min(6, new BlockBasedTableConfig().formatVersion());
    for (int version = 0; version <= latest; version++) {
      BlockBasedTableConfig config = new BlockBasedTableConfig().setFormatVersion(version)
          .setChecksumType(sums[version]).setIndexBlockRestartInterval(8).setBlockSize(1024);
      write(dir.resolve("v" + version + ".sst"), config, codecs[version]);
    }
    try (Options options = new Options();
         EnvOptions env = new EnvOptions();
         SstFileWriter writer = new SstFileWriter(env, options)) {
      writer.open(dir.resolve("delete.sst").toString());
      writer.put(key(1), value(1));
      writer.delete(key(2));
      writer.finish();
    }
    try (Options options = new Options().setCreateIfMissing(true);
         RocksDB db = RocksDB.open(options, dir.resolve("native").toString());
         IngestExternalFileOptions ingest = new IngestExternalFileOptions()) {
      db.put(key(10), new byte[]{42});
      db.ingestExternalFile(List.of(dir.resolve("typescript.sst").toString()), ingest);
      db.verifyChecksum();
      try (RocksIterator it = db.newIterator()) {
        it.seekToFirst();
        for (int i = 0; i < COUNT; i++) {
          if (!it.isValid() || !Arrays.equals(it.key(), key(i)) || !Arrays.equals(it.value(), value(i))
              || !Arrays.equals(db.get(key(i)), value(i))) {
            throw new AssertionError("Mismatch at key " + i);
          }
          it.next();
        }
        it.status();
        if (it.isValid()) throw new AssertionError("Unexpected trailing key");
      }
    }
  }
}
