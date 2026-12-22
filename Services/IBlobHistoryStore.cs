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

        /// <summary>Names the storage blobs are kept in (endpoint, bucket and key prefix), so proofs about one archive are not used for another.</summary>
        string Location { get; }

        /// <summary>
        /// Read the archive block for (productId, bucketId). Returns null if the blob does not exist.
        /// Other errors propagate as exceptions.
        /// </summary>
        Task<ArchivedMinuteBlock> ReadBlobAsync(string productId, int bucketId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Like <see cref="ReadBlobAsync"/> but always GETs from storage, bypassing the in-process cache
        /// (refreshes the cache afterwards). Used to verify what was actually persisted; sets <see cref="ArchivedMinuteBlock.ETag"/>.
        /// </summary>
        Task<ArchivedMinuteBlock> ReadBlobUncachedAsync(string productId, int bucketId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Writes the block only if storage still holds the version <paramref name="expectedETag"/> (null = no blob yet).
        /// False if another writer changed it in between; nothing is written then.
        /// </summary>
        Task<bool> TryWriteBlobAsync(ArchivedMinuteBlock block, string expectedETag, CancellationToken cancellationToken = default);

        /// <summary>Version of the stored blob without reading its content, comparable with <see cref="ArchivedMinuteBlock.ETag"/>; null if there is none.</summary>
        Task<string> ReadETagAsync(string productId, int bucketId, CancellationToken cancellationToken = default);
    }
}
