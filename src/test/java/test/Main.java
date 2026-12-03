package test;

import io.LogStore;

import java.nio.file.Path;

public class Main {
    public static void main(String[] args) {
        LogStore logStore=new LogStore(Path.of("E:\\缓存\\workbuddy\\miniKafka\\src\\test\\java\\test\\log.txt"));
        for (int i = 0; i < 1000; i++)
        {
            String data="hello world"+i;
            logStore.append(data.getBytes());
        }
        byte[] data=logStore.read(10,100);
        if (data!=null)
            System.out.println(new String(data));
    }
}
