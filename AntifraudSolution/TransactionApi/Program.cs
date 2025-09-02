using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using SharedModels;
using TransactionApi.Services;

var builder = WebApplication.CreateBuilder(args);

// Configuración de DbContext para PostgreSQL
var connectionString = builder.Configuration.GetConnectionString("DefaultConnection");
builder.Services.AddDbContext<TransactionDbContext>(options =>
    options.UseNpgsql(connectionString));

// Configuración de Kafka Producer y Consumer
var producerConfig = new ProducerConfig { BootstrapServers = builder.Configuration["Kafka:BootstrapServers"] };
builder.Services.AddSingleton<IProducer<string, string>>(
    new ProducerBuilder<string, string>(producerConfig).Build());
var consumerConfig = new ConsumerConfig
{
    BootstrapServers = builder.Configuration["Kafka:BootstrapServers"],
    GroupId = "transaction-api-group",
    AutoOffsetReset = AutoOffsetReset.Earliest
};
builder.Services.AddSingleton<IConsumer<string, string>>(
    new ConsumerBuilder<string, string>(consumerConfig).Build());

// Otros servicios
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddHostedService<TransactionStatusConsumerService>();

var app = builder.Build();

// Migraciones automáticas (en desarrollo)
using (var scope = app.Services.CreateScope())
{
    var dbContext = scope.ServiceProvider.GetRequiredService<TransactionDbContext>();
    dbContext.Database.Migrate();
}

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();
app.UseAuthorization();
app.MapControllers();

app.Run();