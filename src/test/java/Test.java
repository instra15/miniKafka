import io.mkafka.protocol.Frame;
import io.mkafka.protocol.FrameIO;
import io.mkafka.protocol.LineParser;
import io.mkafka.server.KafkaLiteServer;
import io.mkafka.store.LogStore;

import java.io.BufferedWriter;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.file.Path;

public class Test {

    LogStore logStore=new LogStore(Path.of("E:\\缓存\\workbuddy\\miniKafka\\src\\test\\java\\log.txt"));

    public void testAppend()
    {
        for (int i = 0; i < 1000; i++)
        {
            String data="hello world "+i;
            logStore.append(data.getBytes());
        }
    }

    public void testRead(int offset,int maxByte)
    {
        byte[] data=logStore.read(offset,maxByte);
        if (data==null)
        {
            System.out.println("No data at offset "+offset);
            return;
        }
        System.out.println(new String(data));
    }

    public void testCommandParse(String line)
    {
        try
        {
            LineParser.Command command=LineParser.parse(line);
            System.out.println("Parsed command: "+command);
        }
        catch (Exception e)
        {
            e.printStackTrace();
        }
    }

    public void testErrorMsg(String reason)
    {
        String errorMsg=LineParser.errorMsg(reason);
        System.out.println(errorMsg);
    }

    public void testCommandHandle(String line) throws Exception
    {
        String host="localhost";
        int port=9092;

        //server
        KafkaLiteServer server=new KafkaLiteServer(port,logStore);
        new Thread(server::start).start();

        Thread.sleep(1000);
        System.out.println("---");

        //client
        Socket client=new Socket(host,port);
        BufferedWriter writer=new BufferedWriter(new OutputStreamWriter(client.getOutputStream()));
        writer.write(line+"\n");
        writer.flush();
        Thread.sleep(500);
        writer.write("META\n");
        writer.flush();
        Thread.sleep(500);


        Thread.sleep(5*1000);
        client.close();
        server.close();
        writer.close();
        System.exit(0);
    }

    public void testFrameIOWrite(OutputStream outputStream, Frame frame)
    {
        FrameIO.write(outputStream,frame);
    }

    public Frame testFrameIORead(InputStream inputStream)
    {
        return FrameIO.read(inputStream);
    }


    public static void main(String[] args)
    {
        Test test=new Test();

        try {

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

}
