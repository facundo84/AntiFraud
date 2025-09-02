namespace SharedModels
{
    // Evento de actualización de estado
    public class TransactionStatusUpdateEvent
    {
        public Guid TransactionExternalId { get; set; }
        public TransactionStatus NewStatus { get; set; }
    }
}
