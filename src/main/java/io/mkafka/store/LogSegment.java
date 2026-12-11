package io.mkafka.store;

import java.nio.file.Path;

//日志文件里一条消息 = [4 字节长度][payload]；长度＝payload 字节数（不含自己这 4 字节）。offset = 这条消息"长度字段"的第一个字节在整个 topic 里的绝对位置（跨 segment 连续，不重置）。
//索引文件 = 若干条 16 字节记录：[8 字节 offset][8 字节 position]，position 是这条消息在该 segment 文件内的字节位置。按 offset 升序。
//稀疏：每写满 4KB 日志就在索引里记一条（外加 segment 的第一条必记）。不是每条都记。

public class LogSegment {

    private Path dir;
    private long baseOffset;
    private int maxBytes;

    public LogSegment(Path dir, long baseOffset, int maxBytes) {
        this.dir = dir;
        this.baseOffset = baseOffset;
        this.maxBytes = maxBytes;
    }




}
