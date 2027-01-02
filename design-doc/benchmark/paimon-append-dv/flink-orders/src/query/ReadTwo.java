// SPDX-License-Identifier: Apache-2.0
import com.sun.management.OperatingSystemMXBean;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.CloseableIterator;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.BitSet;
import java.security.MessageDigest;

/** Time each full scan and compare every column to the prior run after stopping the clock. */
final class ReadTwo {
    public static void main(String[] args) throws Exception {
        OperatingSystemMXBean os=(OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
        FileStoreTable table=FileStoreTableFactory.create(LocalFileIO.create(), new Path(args[0]));
        long snapshot=Long.parseLong(args[2]);
        int keys=Integer.parseInt(args[3]);
        if (snapshot!=table.snapshotManager().latestSnapshotId()) {
            table=table.copy(java.util.Collections.singletonMap("scan.snapshot-id",Long.toString(snapshot)));
        }
        ByteBuffer[] results={ByteBuffer.allocate(keys / 2 * 2 * 8),ByteBuffer.allocate(keys / 2 * 2 * 8)};
        BitSet seen=new BitSet(keys);
        System.out.println("pass,snapshot,cpu_s,wall_s,bytes,rows,sha256,parquet_bytes,index_bytes,other_bytes,parquet_streams");
        for (int pass=-2;pass<5;pass++) {
            LakeIO.files.clear();
            seen.clear();
            long start=System.nanoTime();
            long cpu=os.getProcessCpuTime();
            for (Split split : table.newReadBuilder().withProjection(new int[] {0, 1}).newScan().plan().splits()) {
                try (CloseableIterator<InternalRow> rows=table.newReadBuilder().withProjection(new int[] {0, 1}).newRead().createReader(split).toCloseableIterator()) {
                    while(rows.hasNext()) {
                        InternalRow row=rows.next();
                        int id=Math.toIntExact(row.getLong(0));
                        if(id<0||id>=keys||seen.get(id)){throw new IllegalStateException("Duplicate "+id);}
                        seen.set(id);
                        ByteBuffer target=results[id/(keys/2)];
                        target.position((id%(keys/2))*2*8);
                        for(int i=0;i<2;i++){target.putLong(row.getLong(i));}
                    }
                }
            }
            double use=(os.getProcessCpuTime()-cpu)/1e9;
            double wall=(System.nanoTime()-start)/1e9;
            long bytes=0;
            // Group actual read() return values after stopping both clocks.
            long dataBytes=0, indexBytes=0, otherBytes=0, parquetStreams=0;
            java.lang.reflect.Field name = LakeIO.class.getDeclaredField("name");
            name.setAccessible(true);
            for(LakeIO file : LakeIO.files) {
                String path = (String) name.get(file);
                bytes+=file.bytes;
                if (path.endsWith(".parquet")) {
                    dataBytes+=file.bytes;
                    parquetStreams++;
                } else if (path.contains("/index/")) {
                    indexBytes+=file.bytes;
                } else {
                    otherBytes+=file.bytes;
                }
            }
            MessageDigest check=MessageDigest.getInstance("SHA-256");
            for(ByteBuffer target:results){check.update(target.array());}
            String sha=String.format("%064x",new java.math.BigInteger(1,check.digest()));
            if(seen.cardinality()!=keys || !sha.equals(args[1])||snapshot!=table.snapshotManager().snapshot(snapshot).id()||bytes==0) {
                throw new IllegalStateException("Full scan mismatch: "+sha);
            }
            System.out.println(pass+","+snapshot+","+use+","+wall+","+bytes+","+seen.cardinality()+","+sha+","+dataBytes+","+indexBytes+","+otherBytes+","+parquetStreams);
        }
    }
}
