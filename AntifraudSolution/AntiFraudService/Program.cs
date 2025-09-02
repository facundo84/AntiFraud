using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.DependencyInjection;
using AntiFraudService;

IHost host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((hostContext, services) =>
    {
        // Configuración de Kafka
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "antifraud-service-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };
        services.AddSingleton<IConsumer<string, string>>(new ConsumerBuilder<string, string>(consumerConfig).Build());

        var producerConfig = new ProducerConfig { BootstrapServers = "localhost:9092" };
        services.AddSingleton<IProducer<string, string>>(new ProducerBuilder<string, string>(producerConfig).Build());

        services.AddHostedService<AntiFraudHostedService>();
    })
    .Build();

await host.RunAsync();