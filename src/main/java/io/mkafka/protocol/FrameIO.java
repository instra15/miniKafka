package io.mkafka.protocol;

import java.io.*;

public class FrameIO {


    //一帧 = [4 字节长度][1 字节类型][8 字节 seq][body...]
    public static void write(OutputStream outputStream,Frame frame)
    {
        if (frame.bodyLength()> 1<<20 )
        {
            throw new IllegalArgumentException("body > 1MB");
        }
        if (frame.type()<0 || frame.type()>127)
        {
            throw new IllegalArgumentException("未知类型");
        }
        try
        {
            DataOutputStream dos=new DataOutputStream(outputStream);
            int totalLength=1+8+frame.bodyLength();
            dos.writeInt(totalLength);
            dos.writeByte(frame.type());
            dos.writeLong(frame.seq());
            dos.write(frame.body(),0, frame.bodyLength());
            dos.flush();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    //一帧 = [4 字节长度][1 字节类型][8 字节 seq][body...]
    public static Frame read(InputStream inputStream)
    {
        DataInputStream dis=new DataInputStream(inputStream);
        int totalLength;
        try
        {
            totalLength = dis.readInt();
        } catch (EOFException e)
        {
            return null;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        if (totalLength<9 || totalLength>(1<<20))
        {
            throw new IllegalArgumentException("坏帧，长度异常");
        }

        try
        {
            int type = dis.readByte();
            long seq=dis.readLong();
            byte[] body= dis.readNBytes(totalLength-9);
            if (body.length!=totalLength-9)
            {
                throw new EOFException("body 被截断");
            }
            return new Frame(type,seq,body);
        } catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }



}
