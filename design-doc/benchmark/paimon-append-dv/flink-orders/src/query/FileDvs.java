// SPDX-License-Identifier: Apache-2.0
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.KeyValueTableRead;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.splitread.SplitReadProvider;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

/** Compare file-level deletion ratios in the final snapshots. */
final class FileDvs {
    public static void main(String[] args) throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), new Path(args[0]));
        Snapshot latest = table.snapshotManager().snapshot(Long.parseLong(args[1]));
        IndexFileHandler h = table.store().newIndexFileHandler();
        Map<String, DeletionVector> vectors = h.readAllDeletionVectors(BinaryRow.EMPTY_ROW, 0,
             h.scan(latest, DELETION_VECTORS_INDEX, BinaryRow.EMPTY_ROW, 0));
        long rows = 0;
        System.out.println("file,level,rows,deleted,bytes");
        for (ManifestEntry e : table.store().newScan().withSnapshot(latest).plan().files()) {
            DeletionVector v = vectors.get(e.file().fileName());
            long dead = v == null ? 0 : v.getCardinality();
            rows += e.file().rowCount() - dead;
            System.out.println(e.file().fileName()+","+e.level()+","+e.file().rowCount()+","+dead+","+e.file().fileSize());
        }
        if (rows != Integer.parseInt(args[2])) {
            throw new AssertionError("Live rows "+rows);
        }
        System.exit(0);
    }
}
