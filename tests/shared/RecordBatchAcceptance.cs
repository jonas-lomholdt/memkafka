using Confluent.Kafka;

internal static class RecordBatchAcceptance
{
    // Use a fresh partition. Headers require a modern record batch even when
    // the client successfully negotiates the Produce request version.
    public static async Task AssertRoundTripAsync(string bootstrapServers, string topic)
    {
        var partition = new TopicPartition(topic, new Partition(0));
        CompressionType[] codecs =
        [
            CompressionType.None, CompressionType.Gzip, CompressionType.Snappy,
            CompressionType.Lz4, CompressionType.Zstd,
        ];
        var start = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        for (var index = 0; index < codecs.Length; index++)
        {
            var batchLog = new System.Collections.Concurrent.ConcurrentQueue<string>();
            using var producer = new ProducerBuilder<string, string>(new ProducerConfig
            {
                BootstrapServers = bootstrapServers,
                CompressionType = codecs[index],
                MessageTimeoutMs = 5_000,
                Debug = "msg",
            })
                .SetLogHandler((_, log) =>
                {
                    if (log.Facility == "PRODUCE")
                    {
                        batchLog.Enqueue(log.Message);
                    }
                })
                .Build();
            var delivery = await producer.ProduceAsync(partition, new Message<string, string>
            {
                Key = codecs[index].ToString(),
                Value = new string('x', 1024),
                Timestamp = new Timestamp(start + index, TimestampType.CreateTime),
                Headers = new Headers { { "binary", [0, (byte)index, 255] } },
            });
            // A successful delivery can hide librdkafka falling back to no compression.
            var codec = codecs[index] == CompressionType.None ? "uncompressed" : codecs[index].ToString();
            if (!batchLog.Any(line => line.Contains("MsgVersion 2,")
                && line.EndsWith($", {codec})", StringComparison.OrdinalIgnoreCase)))
            {
                throw new InvalidOperationException(
                    $"expected record batch v2 with {codec}, got {string.Join(" | ", batchLog)}");
            }
            if (delivery.Offset != new Offset(index))
            {
                throw new InvalidOperationException(
                    $"{codecs[index]} delivery at {delivery.TopicPartitionOffset}, expected offset {index}");
            }
        }

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = $"batch-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
        }).Build();
        consumer.Assign(new TopicPartitionOffset(partition, Offset.Beginning));
        for (var index = 0; index < codecs.Length; index++)
        {
            var record = consumer.Consume(TimeSpan.FromSeconds(5));
            if (record is null || record.Offset != new Offset(index)
                || record.Message.Key != codecs[index].ToString()
                || record.Message.Value != new string('x', 1024)
                || record.Message.Timestamp.Type != TimestampType.CreateTime
                || record.Message.Timestamp.UnixTimestampMs != start + index
                || !record.Message.Headers.TryGetLastBytes("binary", out var header)
                || !header.AsSpan().SequenceEqual(new byte[] { 0, (byte)index, 255 }))
            {
                throw new InvalidOperationException(
                    $"{codecs[index]} record mismatch at {partition}@{index}, received {record?.TopicPartitionOffset}");
            }
        }
        consumer.Close();
        Console.WriteLine("pass   keys, binary headers and timestamps survive all five compression settings");
    }
}
