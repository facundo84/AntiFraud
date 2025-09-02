using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using SharedModels;
using System.Text.Json;

namespace TransactionApi.Services;
public class TransactionStatusConsumerService : IHostedService
{
    private readonly IConsumer<string, string> _consumer;
    private readonly IServiceProvider _serviceProvider;

    public TransactionStatusConsumerService(IConsumer<string, string> consumer, IServiceProvider serviceProvider)
    {
        _consumer = consumer;
        _serviceProvider = serviceProvider;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _consumer.Subscribe("transaction-status-topic");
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
                var updateEvent = JsonSerializer.Deserialize<TransactionStatusUpdateEvent>(consumeResult.Message.Value);

                using (var scope = _serviceProvider.CreateScope())
                {
                    var dbContext = scope.ServiceProvider.GetRequiredService<TransactionDbContext>();
                    var transaction = await dbContext.Transactions.FirstOrDefaultAsync(t => t.TransactionExternalId == updateEvent.TransactionExternalId);
                    if (transaction != null)
                    {
                        transaction.Status = (int)updateEvent.NewStatus;
                        await dbContext.SaveChangesAsync();
                    }
                }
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