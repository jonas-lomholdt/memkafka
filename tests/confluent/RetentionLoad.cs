using System.Diagnostics;
using Confluent.Kafka;

// Isolated synthetic workload. Exercise sustained delivery and intentional expiry separately.
static class RetentionLoad
{
    static readonly byte[][] Payloads = [new byte[1024], new byte[4096], new byte[16384], new byte[65536]];

    static byte[] Payload(int index) => (index % 100) switch
    {
        < 60 => Payloads[0],
        < 90 => Payloads[1],
        < 99 => Payloads[2],
        _ => Payloads[3]
    };

    static IConsumer<string, byte[]> Consumer(string servers, string group)
        => new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = servers, GroupId = group, EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest, AllowAutoCreateTopics = false,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        }).Build();

    public static async Task Run(MemKafkaEndpoints endpoints, int count)
    {
        var servers = endpoints.BootstrapServers;
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = servers, EnableIdempotence = true, MessageTimeoutMs = 30_000,
            CompressionType = CompressionType.None, LingerMs = 5,
        }).Build();

        async Task Send(string topic, int index, byte[] payload)
        {
            var delivery = await producer.ProduceAsync(new TopicPartition(topic, 0),
                new Message<string, byte[]> { Key = index.ToString(), Value = payload });
            if (delivery.Offset.Value != index)
                throw new InvalidOperationException($"unexpected delivery {delivery.TopicPartitionOffset}");
        }

        await Send("quiet", 0, Payload(0));
        await Send("burst", 0, Payload(0));
        await Send("events", 0, Payload(0));
        using (var stalled = Consumer(servers, "stalled"))
        {
            stalled.Subscribe("burst");
            var first = stalled.Consume(TimeSpan.FromSeconds(15)) ?? throw new TimeoutException("burst");
            stalled.Commit(first);
            stalled.Close();
        }

        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        using var ready = new CountdownEvent(2);
        void Read(string group)
        {
            using var reader = Consumer(servers, group);
            reader.Subscribe("events");
            for (var index = 0; index < count; index++)
            {
                var record = reader.Consume(timeout.Token);
                if (record.Offset.Value != index || record.Partition.Value != 0 ||
                    record.Message.Key != index.ToString() ||
                    !record.Message.Value.AsSpan().SequenceEqual(Payload(index)))
                    throw new InvalidOperationException($"{group} expected {index}, got {record.TopicPartitionOffset}");
                if (index % 1000 == 0 || index == count - 1) reader.Commit(record);
                if (index == 0) ready.Signal();
            }
            reader.Close();
        }

        async Task Produce()
        {
            if (!ready.Wait(TimeSpan.FromSeconds(20), timeout.Token))
                throw new TimeoutException("consumer groups did not start");
            // Overflow the 2 MiB reservation while both readers are active.
            var pressure = Task.WhenAll(Enumerable.Range(1, 80).Select(i => Send("burst", i, Payloads[3])));
            for (var start = 1; start < count; start += 500)
            {
                var chunk = Enumerable.Range(start, Math.Min(500, count - start));
                await Task.WhenAll(chunk.Select(i => Send("events", i, Payload(i))));
                await Task.Delay(10, timeout.Token);
            }
            await pressure;
        }

        var clock = Stopwatch.StartNew();
        var readers = new[] { Task.Run(() => Read("reader-a")), Task.Run(() => Read("reader-b")) };
        await Task.WhenAll(readers.Append(Produce()));
        clock.Stop();

        using var audit = Consumer(servers, "audit");
        var low = audit.QueryWatermarkOffsets(new TopicPartition("burst", 0), TimeSpan.FromSeconds(10)).Low.Value;
        if (low <= 1) throw new InvalidOperationException("burst failed to trigger eviction");
        audit.Assign(new TopicPartitionOffset("quiet", 0, Offset.Beginning));
        var quiet = audit.Consume(TimeSpan.FromSeconds(10));
        if (quiet?.Offset.Value != 0 || !quiet.Message.Value.AsSpan().SequenceEqual(Payload(0)))
            throw new InvalidOperationException("quiet record was lost");
        audit.Close();

        using var http = new HttpClient();
        var metrics = await http.GetStringAsync($"{endpoints.SchemaRegistryUrl}/metrics");
        void Require(string line)
        {
            if (!metrics.Split('\n').Contains(line)) throw new InvalidOperationException($"missing {line}\n{metrics}");
        }
        Require("memkafka_topic_evicted_batches_total{topic=\"events\"} 0");
        Require("memkafka_topic_reserved_bytes{topic=\"burst\"} 2097152");
        Require($"memkafka_consumer_expired_records{{group=\"stalled\",topic=\"burst\",partition=\"0\"}} {low - 1}");
        foreach (var group in new[] { "reader-a", "reader-b" })
            Require($"memkafka_consumer_lag_records{{group=\"{group}\",topic=\"events\",partition=\"0\"}} 0");
        Console.WriteLine($"PASS   {count} mixed-size messages verified by both groups in {clock.Elapsed.TotalSeconds:F2}s, " +
            $"quiet record retained, stalled group missed {low - 1} records as expected");
    }
}
