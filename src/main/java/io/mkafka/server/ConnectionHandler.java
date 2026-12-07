package io.mkafka.server;

import io.mkafka.Exceptions.ParseException;
import io.mkafka.protocol.LineParser;
import io.mkafka.store.LogStore;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class ConnectionHandler implements Runnable{

    private final Socket socket;
    private final LogStore logFile;
    private final BufferedReader bufferedReader;
    private final BufferedWriter bufferedWriter;

    private volatile boolean running=true;

    public ConnectionHandler(Socket socket, LogStore logFile) {
        this.socket = socket;
        this.logFile = logFile;
        try {
            bufferedReader=new BufferedReader(new InputStreamReader(socket.getInputStream()));
            bufferedWriter=new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void run() {
        try
        {
            while (running)
            {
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
        catch (ParseException e)
        {
            System.out.println("Error: Command is invalid");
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
        String ret;
        switch (command.type())
        {
            case PRODUCE:
                data=command.payload().getBytes(StandardCharsets.UTF_8);
                logFile.append(data);
                ret="Ok: "+new String(data,StandardCharsets.UTF_8);
                break;

            case FETCH:
                data = logFile.read(command.offset(),command.maxBytes());
                if (data!=null)
                {
                    ret=new String(data,StandardCharsets.UTF_8);
                }
                else
                    ret="NO_MORE";
                break;

            case META:
                ret="NEXT: "+logFile.nextOffset();
                break;

            case QUIT:
                running=false;
                ret="BYE";
                break;

            default:
                ret="ERROR: bad command";
        }
        System.out.println(ret);

        try {
            bufferedWriter.write(ret+"\n");
            bufferedWriter.flush();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }


    }




}
