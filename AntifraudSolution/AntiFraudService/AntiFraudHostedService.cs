using Confluent.Kafka;
using SharedModels;
using System.Text.Json;
using Microsoft.Extensions.Hosting;

namespace AntiFraudService
{
    public class AntiFraudHostedService : IHostedService
    {
        private readonly IConsumer<string, string> _consumer;
        private readonly IProducer<string, string> _producer;

        public AntiFraudHostedService(IConsumer<string, string> consumer, IProducer<string, string> producer)
        {
            _consumer = consumer;
            _producer = producer;
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _consumer.Subscribe("transaction-created-topic");
            Task.Run(() => StartConsuming(cancellationToken), cancellationToken);
            return Task.CompletedTask;
        }

        private async Task StartConsuming(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(cancellationToken);
                    var transactionEvent = JsonSerializer.Deserialize<TransactionCreatedEvent>(consumeResult.Message.Value);
                    Console.WriteLine($"Procesando transacción: {transactionEvent.TransactionExternalId}");

                    // Lógica de validación antifraude
                    var newStatus = TransactionStatus.Approved;
                    if (transactionEvent.Value > 2000)
                    {
                        newStatus = TransactionStatus.Rejected;
                        Console.WriteLine($"Transacción rechazada por valor > 2000. ID: {transactionEvent.TransactionExternalId}");
                    }

                    // Publicar el resultado
                    var updateEvent = new TransactionStatusUpdateEvent
                    {
                        TransactionExternalId = transactionEvent.TransactionExternalId,
                        NewStatus = newStatus
                    };
                    var jsonUpdateEvent = JsonSerializer.Serialize(updateEvent);
                    await _producer.ProduceAsync("transaction-status-topic",
                        new Message<string, string> { Key = updateEvent.TransactionExternalId.ToString(), Value = jsonUpdateEvent },
                        cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Error al consumir mensaje de Kafka: {ex.Message}");
                }
            }
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _consumer.Close();
            return Task.CompletedTask;
        }
    }
}