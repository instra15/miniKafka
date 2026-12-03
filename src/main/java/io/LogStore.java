package io;

import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

public class LogStore {

    private final FileInputStream fileInputStream;
    private final FileOutputStream fileOutputStream;
    private final File logFile;
    private long currentOffset;

    public LogStore(Path path) {
        logFile=new File(path.toString());
        currentOffset=0;
        if (!logFile.exists()) {
            try {
                if (!logFile.createNewFile())
                {
                    throw new RuntimeException("Failed to create log file: " + logFile);
                }
            } catch (Exception e) {
                throw new RuntimeException("Failed to create log file: " + logFile, e);
            }
        }

        try {
            fileInputStream=new FileInputStream(logFile);
            fileOutputStream=new FileOutputStream(logFile,true);
        }
        catch (FileNotFoundException e)
        {
            throw new RuntimeException("Failed to open log file: " + logFile, e);}
        }

    public long append(byte[] data) {
        if (data==null)
        {
            return currentOffset;
        }
        for (byte datum : data) {
            if (datum == '\n') {
                throw new IllegalArgumentException("Data cannot contain newline characters");
            }
        }
        try {
            long head = fileOutputStream.getChannel().position();
            fileOutputStream.write(data);
            fileOutputStream.write('\n');
            fileOutputStream.flush();
            currentOffset=fileInputStream.getChannel().position();
            return head;
        } catch (IOException e) {
            throw new RuntimeException("Failed to append data to log file", e);
        }
    }

    public byte[] read(long offset,int maxByte)
    {
        if (offset>currentOffset)
        {
            return null;
        }
        try {
            fileInputStream.getChannel().position(offset);          // 真正定位到 offset
            byte[] res=new byte[maxByte];
            for (int i=0;i<maxByte;i++)
            {
                int l=fileInputStream.read();
                if (l==-1)
                {
                    break;
                }
                if ((char)l!='\n')
                {
                    res[i]=(byte)l;
                }
                else
                {
                    break;
                }
            }
            return res;
        }
        catch (Exception e)
        {
            throw new RuntimeException("Failed to read data from log file", e);
        }

    }

    public long nextOffset()
    {
        return currentOffset+1;
    }

    private void recover()
    {
        int cur;
        long lastComplete=0;
        try(FileChannel fileChannel=fileInputStream.getChannel())
        {
            while((cur=fileInputStream.read())!=-1)
            {
                if (cur=='\n')
                {
                    lastComplete=fileChannel.position();
                }
            }
            if (lastComplete>0&&lastComplete<fileChannel.size())
            {
                fileChannel.truncate(lastComplete);
            }
        }
        catch (Exception e)
        {
            throw new RuntimeException("Failed to recover log file", e);
        }


    }

    public void close() {
        try {
            if (fileInputStream != null) {
                fileInputStream.close();
            }
            if (fileOutputStream != null) {
                fileOutputStream.close();
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to close log file", e);
        }
    }



}
