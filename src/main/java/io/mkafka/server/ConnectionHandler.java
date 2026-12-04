package io.mkafka.server;

import io.mkafka.protocol.LineParser;
import io.mkafka.store.LogStore;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class ConnectionHandler implements Runnable{

    private final Socket socket;
    private final LogStore logFile;

    private LineParser lineParser;
    private volatile boolean running=true;


    public ConnectionHandler(Socket socket, LogStore logFile)
    {
        this.socket=socket;
        this.logFile=logFile;
    }



    @Override
    public void run() {
        try
        {
            while (running)
            {
                BufferedReader bufferedReader=new BufferedReader(new InputStreamReader(socket.getInputStream()));
                String line=bufferedReader.readLine();
                if (line==null)
                {
                    System.out.println("client disconnected: "+socket.getInetAddress().getHostAddress());
                    break;
                }
                handle(LineParser.parse(line));
            }

        }
        catch (IOException e)
        {
            System.out.println("client disconnected: "+socket.getInetAddress().getHostAddress());
        }
        finally {
            try {
                socket.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }

    }

    public void handle(LineParser.Command command)
    {
        if (command==null)
        {
            System.out.println("ERROR: null command");
            return;
        }
        byte[] data;
        switch (command.type())
        {
            case PRODUCE:
                data=command.payload().getBytes(StandardCharsets.UTF_8);
                logFile.append(data);
                System.out.println("OK: "+new String(data,StandardCharsets.UTF_8));
                break;

            case FETCH:
                data = logFile.read(command.offset(),command.maxBytes());
                if (data!=null )
                    System.out.println(new String(data,StandardCharsets.UTF_8));
                else
                    System.out.println("NO_MORE");
                break;

            case META:
                System.out.println("NEXT: "+logFile.nextOffset());
                break;

            case QUIT:
                running=false;
                System.out.println("BYE");
                break;

            default:
                System.out.println("ERROR: bad command");
        }


    }




}
