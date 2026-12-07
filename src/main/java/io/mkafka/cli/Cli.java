package io.mkafka.cli;

import java.io.*;
import java.net.Socket;

public class Cli {



    public static void main(String[] args) {

        if (args.length<3||args.length>6)
        {
            printHelp();
            return;
        }
        StringBuilder line=new StringBuilder();
        String cmd=args[0];
        String host=args[1];
        int port=Integer.parseInt(args[2]);
        switch (cmd) {
            case "produce" -> {
                if (args.length != 5) {
                    printHelp();
                    return;
                }
                String topic = args[3];
                String payload = args[4];
                line.append("PRODUCE ").append(topic).append(" ").append(payload);
            }
            case "fetch" -> {
                if (args.length != 5) {
                    printHelp();
                    return;
                }
                long offset = Long.parseLong(args[3]);
                int maxBytes = Integer.parseInt(args[4]);
                line.append("FETCH ").append(offset).append(" ").append(maxBytes);
            }
            case "meta" -> {
                if (args.length != 3) {
                    printHelp();
                    return;
                }
                line.append("META");
            }
            default -> {
                printHelp();
                return;
            }
        }
        send(host,port,line.toString());


    }

    public static void printHelp()
    {
        System.out.println("""
                用法:produce <host> <port> <topic> <payload...>
                    fetch <host> <port> <offset> <maxBytes>
                    meta <host> <port>""");
    }

    public static void send(String host, int port, String line)
    {

        try (Socket socket=new Socket(host, port);
            BufferedWriter bufferedWriter=new BufferedWriter(new OutputStreamWriter(socket.getOutputStream()));
             BufferedReader bufferedReader=new BufferedReader(new InputStreamReader(socket.getInputStream())))
        {
            bufferedWriter.write(line+"\n");
            bufferedWriter.flush();
            Thread.sleep(500);
            String msg=bufferedReader.readLine();
            System.out.println(msg);

        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        }

    }




}
