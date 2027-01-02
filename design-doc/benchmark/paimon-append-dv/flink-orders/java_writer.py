# SPDX-License-Identifier: Apache-2.0
"""Adapt a private copy of the harness only for the optional Java writer control."""
def adapt(root):
    def replace(name, old, new):
        path = root / name
        source = path.read_text()
        if source.count(old) != 1:
            raise ValueError("Unexpected harness version in " + name)
        path.write_text(source.replace(old, new))

    file = 'cn/PaimonDeletionVectorWriter.java'
    p = root / file
    text = p.read_text()
    start = text.index('        long targetRows', text.index('    private void writeChanges(ArrowBatchData'))
    end = text.index('\n    }', start)
    replace(file, text[start:end], '''        int i = 0;
        for (InternalRow row : records) {
            long offset = batch.getBaseLogOffset() + i;
            byte[] key = encoder.encodeKey(keyRow.replaceRow(row));
            ChangeType type = batch.getChangeType(i++);
            if (type == ChangeType.DELETE) {
                index.add(key, offset, -1, -1);
            } else if (type == ChangeType.INSERT || type == ChangeType.UPDATE_AFTER) {
                appendWriter(offset).append(row, key, offset, index);
            } else {
                throw new IOException("Unexpected change type: " + type);
            }
        }''')
    replace('cn/Meters.java', 'Advice.to(Add.class).on(named("addElement"))',
            'Advice.to(Add.class).on(named("addElement").and(not(isBridge())))')
    replace('cn/Meters.java', 'if(w>=0 && w<428) Meters.rowCounts[w]++;', '''if (w >= 0 && w < 428) {
                if (Meters.rewriting.get() != null) {
                    Meters.compactRows[w]++;
                } else {
                    Meters.rowCounts[w]++;
                }
            }''')
