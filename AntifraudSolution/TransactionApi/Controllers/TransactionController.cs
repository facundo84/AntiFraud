using Confluent.Kafka;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using SharedModels;
using System.Text.Json;
using TransactionApi.Entities;

[ApiController]
[Route("api/[controller]")]
public class TransactionController : ControllerBase
{
    private readonly TransactionDbContext _dbContext;
    private readonly IProducer<string, string> _producer;

    public TransactionController(TransactionDbContext dbContext, IProducer<string, string> producer)
    {
        _dbContext = dbContext;
        _producer = producer;
    }

    [HttpPost]
    public async Task<IActionResult> CreateTransaction([FromBody] CreateTransactionDto transactionDto)
    {
        var newTransaction = new Transaction
        {
            TransactionExternalId = Guid.NewGuid(),
            SourceAccountId = transactionDto.SourceAccountId,
            TargetAccountId = transactionDto.TargetAccountId,
            TransferTypeId = transactionDto.TransferTypeId,
            Value = transactionDto.Value,
            Status = (int)TransactionStatus.Pending,
            CreatedAt = DateTime.UtcNow
        };

        _dbContext.Transactions.Add(newTransaction);
        await _dbContext.SaveChangesAsync();

        // Publicar evento en Kafka
        var transactionEvent = new TransactionCreatedEvent
        {
            TransactionExternalId = newTransaction.TransactionExternalId,
            SourceAccountId = newTransaction.SourceAccountId,
            TargetAccountId = newTransaction.TargetAccountId,
            TransferTypeId = newTransaction.TransferTypeId,
            Value = newTransaction.Value,
            CreatedAt = newTransaction.CreatedAt
        };
        var jsonEvent = JsonSerializer.Serialize(transactionEvent);
        await _producer.ProduceAsync("transaction-created-topic",
            new Message<string, string> { Key = newTransaction.TransactionExternalId.ToString(), Value = jsonEvent });

        return CreatedAtAction(nameof(GetTransaction), new { id = newTransaction.TransactionExternalId }, newTransaction);
    }

    [HttpGet("{id}")]
    public async Task<IActionResult> GetTransaction(Guid id)
    {
        var transaction = await _dbContext.Transactions.FirstOrDefaultAsync(t => t.TransactionExternalId == id);
        if (transaction == null)
        {
            return NotFound();
        }
        return Ok(transaction);
    }
}