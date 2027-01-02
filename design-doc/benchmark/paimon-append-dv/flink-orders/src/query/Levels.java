// SPDX-License-Identifier: Apache-2.0
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;

import java.io.PrintWriter;
import java.util.HashMap;
import java.util.Map;

/** Examine every retained snapshot after the process has stopped. */
final class Levels {
    /** Accept a warehouse path and output file path. */
    public static void main(String[] args) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("metastore", "filesystem");
        options.put("warehouse", args[0]);
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(Options.fromMap(options)));
                PrintWriter out = new PrintWriter(args[1], "UTF-8")) {
            FileStoreTable table = (FileStoreTable) catalog.getTable(new Identifier("fluss", "pilot"));
            out.println("snapshot,kind,bucket,level,file,bytes,rows");
            long last = table.snapshotManager().latestSnapshotId();
            for (long id = 1; id <= last; id++) {
                Snapshot snapshot = table.snapshotManager().snapshot(id);
                for (ManifestEntry e : table.store().newScan().withSnapshot(snapshot).plan().files()) {
                    out.println(id + "," + snapshot.commitKind() + "," + e.bucket() + "," + e.level()
                            + "," + e.file().fileName() + "," + e.file().fileSize() + "," + e.file().rowCount());
                }
            }
        }
    }
}
