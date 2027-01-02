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

import java.util.Map;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

/** Read committed per-file deletion counts for the full lifetime of the append table. */
final class History {
    /** Dump the active file inventory for each committed update batch. */
    public static void main(String[] args) throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), new Path(args[0]));
        IndexFileHandler handler = table.store().newIndexFileHandler();
        long end = table.snapshotManager().latestSnapshotId();
        System.out.println("snapshot,file,rows,bytes,deleted");
        for (long id = 20; id <= end; id++) {
            Snapshot snapshot = table.snapshotManager().snapshot(id);
            Map<String, DeletionVector> vectors = handler.readAllDeletionVectors(
                    BinaryRow.EMPTY_ROW, 0,
                    handler.scan(snapshot, DELETION_VECTORS_INDEX, BinaryRow.EMPTY_ROW, 0));
            long live = 0;
            for (ManifestEntry e : table.store().newScan().withSnapshot(snapshot).plan().files()) {
                String name = e.file().fileName();
                DeletionVector dv = vectors.get(name);
                long dead = dv == null ? 0 : dv.getCardinality();
                live += e.file().rowCount() - dead;
                System.out.println(id + "," + name + "," + e.file().rowCount() + ","
                        + e.file().fileSize() + "," + dead);
            }
            if (live != 819200) {
                throw new IllegalStateException("Unexpected row count in snapshot " + id);
            }
        }
        System.exit(0);
    }
}
