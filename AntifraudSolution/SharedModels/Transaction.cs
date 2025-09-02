using System.ComponentModel.DataAnnotations;

namespace SharedModels
{
    public class Transaction
    {
        [Key]
        public Guid TransactionExternalId { get; set; }
        public Guid SourceAccountId { get; set; }
        public Guid TargetAccountId { get; set; }
        public int TransferTypeId { get; set; }
        public decimal Value { get; set; }
        public int Status { get; set; } // 1: Pendiente, 2: Aprobado, 3: Rechazado
        public DateTime CreatedAt { get; set; }
    }
}
