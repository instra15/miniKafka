package io.mkafka.protocol;

import io.mkafka.Exceptions.ParseException;
import io.mkafka.enums.CmdType;

public class LineParser {

    public record Command(CmdType type, String topic, String payload, long offset, int maxBytes){}

    public static Command parse(String line)
    {
        String[] parts=line.trim().split("\\s+",3);
        if (parts.length<1 || line==null || line.trim().isEmpty())
        {
            throw new ParseException("Invalid command line: "+line);
        }
        CmdType cmdType=CmdType.valueOf(parts[0]);
        String topic=null;
        String payload=null;
        long offset=-1;
        int maxBytes=-1;
        switch (cmdType)
        {
            case PRODUCE:
                if (parts.length!=3)
                {
                    throw new ParseException("Invalid PRODUCE command line: "+line);
                }
                topic=parts[1];
                payload=parts[2];
                break;
            case FETCH:
                if (parts.length!=3)
                {
                    throw new ParseException("Invalid FETCH command line: "+line);
                }
                offset=Long.parseLong(parts[1]);
                maxBytes=Integer.parseInt(parts[2]);
                break;
            case META:
                break;
            case QUIT:
                if (parts.length!=1)
                {
                    throw new ParseException("Invalid "+cmdType+" command line: "+line);
                }
                break;
            default:
                throw new ParseException("Unknown command type: "+cmdType);
        }
        return new Command(cmdType,topic,payload,offset,maxBytes);
    }

    public static String errorMsg(String reason)
    {
        return "ERROR: "+reason;
    }


}
