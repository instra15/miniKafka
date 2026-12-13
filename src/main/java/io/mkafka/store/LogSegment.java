package io.mkafka.store;

import java.io.*;
import java.nio.file.Path;

//日志文件里一条消息 = [4 字节长度][payload]；长度＝payload 字节数（不含自己这 4 字节）。offset = 这条消息"长度字段"的第一个字节在整个 topic 里的绝对位置（跨 segment 连续，不重置）。
//索引文件 = 若干条 16 字节记录：[8 字节 offset][8 字节 position]，position 是这条消息在该 segment 文件内的字节位置。按 offset 升序。
//稀疏：每写满 4KB 日志就在索引里记一条（外加 segment 的第一条必记）。不是每条都记。

public class LogSegment {

    //全局
    private final int maxBytes;
    private long baseOffset;

    private final File log;
    private final File index;

    private final RandomAccessFile logRaf;
    private final RandomAccessFile indexRaf;

    //文件内
    private long logSize;
    private long logLastIndexOffset;

    public record SegmentIndex(long index,long position){}

    /**
     *
     * @param dir 段文件所在的目录路径。
     * @param baseOffset 该段的基线偏移量（段内第一条消息的绝对 offset）
     * @param maxBytes 该段允许的最大字节数（用于 append 时的容量预判）。
     */
    public LogSegment(Path dir, long baseOffset, int maxBytes) {
        this.maxBytes=maxBytes;
        this.baseOffset=baseOffset;
        String logName,indexName;
        logName=String.format("%020d",baseOffset)+".log";
        indexName=String.format("%020d",baseOffset)+".index";
        log=dir.resolve(logName).toFile();
        index=dir.resolve(indexName).toFile();

        try {
            if (!log.exists()) {
                if (!log.createNewFile()) {
                    throw new IOException("文件创建失败");
                }
            }
            if (!index.exists()) {
                if (!index.createNewFile()) {
                    throw new IOException("文件创建失败");
                }
            }
        } catch (IOException e) {
            e.printStackTrace();
        }

        try {
            logRaf=new RandomAccessFile(log.toPath().toString(),"rw");
            indexRaf=new RandomAccessFile(index.toPath().toString(),"rw");
        } catch (FileNotFoundException e) {
            throw new RuntimeException(e);
        }

        this.logSize =log.length();
        this.logLastIndexOffset =0;
    }

    public long append(byte[] payload)
    {
        if (logSize +4+payload.length>maxBytes)
        {
            return -1;
        }

        if (logSize ==0 || logSize - logLastIndexOffset >=4096)
        {
            try {
                indexRaf.writeLong(baseOffset+logSize);
                indexRaf.writeLong(logSize);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
        try {

            logLastIndexOffset =logRaf.getFilePointer();

            logRaf.writeInt(payload.length);
            logRaf.write(payload);
            long logOffset=baseOffset+logSize;
            logSize +=4+payload.length;

            return logOffset;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }


    }

    public



}
