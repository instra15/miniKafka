package io.mkafka.protocol;

import java.lang.reflect.Array;

public record Frame(int type,long seq,byte[] body)
{
    public int bodyLength()
    {
        return Array.getLength(body);
    }
}