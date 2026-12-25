using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.SkyBazaar.Models;

namespace Coflnet.Sky.SkyAuctionTracker.Services
{
    /// <summary>
    /// Abstraction over the cold-tier blob storage for 30-day minute archive blocks.
    /// Implementations are expected to be thread-safe.
    /// </summary>
    public interface IBlobHistoryStore
    {
        /// <summary>True if cold-tier writes/reads should be attempted (i.e. config is complete).</summary>
        bool IsEnabled { get; }

        /// <summary>
        /// Read the archive block for (productId, bucketId). Returns null if the blob does not exist.
        /// Other errors propagate as exceptions.
        /// </summary>
        Task<ArchivedMinuteBlock> ReadBlobAsync(string productId, int bucketId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Like <see cref="ReadBlobAsync"/> but always GETs from storage, bypassing the in-process cache
        /// (refreshes the cache afterwards). Used to verify what was actually persisted.
        /// </summary>
        Task<ArchivedMinuteBlock> ReadBlobUncachedAsync(string productId, int bucketId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Write the archive block for (productId, bucketId) if the stored blob still has the version <see cref="ArchivedMinuteBlock.ETag"/>
        /// (null: does not exist yet). Returns false without writing if another writer was faster.
        /// </summary>
        Task<bool> WriteBlobAsync(ArchivedMinuteBlock block, CancellationToken cancellationToken = default);

        /// <summary>Where the blobs are stored; another value means another archive.</summary>
        string Location { get; }

        /// <summary>Current version of the stored blob, null if it does not exist.</summary>
        Task<string> ReadETagAsync(string productId, int bucketId, CancellationToken cancellationToken = default);
    }
}
