using System;
using System.Text.Json;
using System.Threading.Tasks;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;

namespace EventProducer
{
    class Program
    {
        private const string eventHubName = "events"; // Change if your hub name is different

        // 🔑 Paste your Event Hub SEND connection string below (NOT the listen one)
        private const string connectionString = "<PASTE_YOUR_SEND_CONNECTION_STRING>";

        static async Task Main()
        {
            Console.WriteLine("📤 Starting Event Hub producer...");
            await SendBatchAsync(10); // sends 10 test events
            Console.WriteLine("✅ Done sending events!");
        }

        private static async Task SendBatchAsync(int count)
        {
            // Create producer client
            await using var producerClient = new EventHubProducerClient(connectionString, eventHubName);

            // Create a batch of events
            using EventDataBatch eventBatch = await producerClient.CreateBatchAsync();

            var rand = new Random();

            for (int i = 0; i < count; i++)
            {
                var evt = new
                {
                    event_id = Guid.NewGuid(),
                    ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    user_id = $"user_{rand.Next(1, 1000)}",
                    type = new[] { "click", "view", "purchase" }[rand.Next(0, 3)],
                    payload = new { value = rand.NextDouble() }
                };

                string json = JsonSerializer.Serialize(evt);
                eventBatch.TryAdd(new EventData(new BinaryData(json)));
                Console.WriteLine($"➡️ Sent: {json}");
            }

            await producerClient.SendAsync(eventBatch);
        }
    }
}
