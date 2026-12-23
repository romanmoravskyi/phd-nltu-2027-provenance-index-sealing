namespace PhD.Flink.Test.Common.Serialization;

using Avro.IO;
using Avro.Reflect;
using Avro.Specific;
using Confluent.Kafka;

public class AvroSerializer<TMessage> : ISerializer<TMessage> where TMessage : ISpecificRecord
{
    public byte[] Serialize(TMessage message, SerializationContext context)
    {
        using var stream = new MemoryStream();

        var writer = new ReflectWriter<TMessage>(message.Schema);
        var binaryEncoder = new BinaryEncoder(stream);

        writer.Write(message, binaryEncoder);

        return stream.ToArray();
    }
}
