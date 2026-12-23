namespace PhD.Flink.Test.Common.Serialization;

using Avro;
using Avro.IO;
using Avro.Reflect;
using Avro.Specific;
using Confluent.Kafka;

public class AvroDeserializer<TMessage> : IDeserializer<TMessage> where TMessage : class, ISpecificRecord, new()
{
    private readonly Schema schema;

    public AvroDeserializer()
    {
        schema = new TMessage().Schema;
    }

    public TMessage Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull)
        {
            return new TMessage();
        }

        using var stream = new MemoryStream(data.ToArray());
        var reader = new ReflectReader<TMessage>(schema, schema);
        var binaryDecoder = new BinaryDecoder(stream);

        return reader.Read(new TMessage(), binaryDecoder);
    }
}
