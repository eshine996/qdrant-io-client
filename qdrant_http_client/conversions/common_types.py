# Derived from qdrant-client (Apache-2.0): qdrant_client/conversions/common_types.py
# Simplified for qdrant-http-client: REST types only, no numpy, no gRPC.
from collections.abc import Sequence
from uuid import UUID

from qdrant_http_client.models import models as rest

type Filter = rest.Filter
type SearchParams = rest.SearchParams
type PayloadSelector = rest.PayloadSelector
type Distance = rest.Distance
type HnswConfigDiff = rest.HnswConfigDiff
type VectorsConfigDiff = rest.VectorsConfigDiff
type QuantizationConfigDiff = rest.QuantizationConfigDiff
type OptimizersConfigDiff = rest.OptimizersConfigDiff
type CollectionParamsDiff = rest.CollectionParamsDiff
type WalConfigDiff = rest.WalConfigDiff
type QuantizationConfig = rest.QuantizationConfig
type PointId = int | str | UUID
type PayloadSchemaType = rest.PayloadSchemaType | rest.PayloadSchemaParams
type PointStruct = rest.PointStruct
type Batch = rest.Batch
type Points = Batch | Sequence[rest.PointStruct]
type PointInsertOperations = rest.PointInsertOperations
type PointsSelector = list[PointId] | rest.Filter | rest.PointsSelector
type LookupLocation = rest.LookupLocation
type RecommendStrategy = rest.RecommendStrategy
type OrderBy = rest.OrderByInterface
type ShardingMethod = rest.ShardingMethod
type ShardKey = rest.ShardKey
type ShardKeySelector = rest.ShardKeySelector

type AliasOperations = (
    rest.CreateAliasOperation | rest.RenameAliasOperation | rest.DeleteAliasOperation
)
type Payload = rest.Payload

type ScoredPoint = rest.ScoredPoint
type UpdateResult = rest.UpdateResult
type Record = rest.Record
type CollectionsResponse = rest.CollectionsResponse
type CollectionInfo = rest.CollectionInfo
type CountResult = rest.CountResult
type SnapshotDescription = rest.SnapshotDescription
type SparseVector = rest.SparseVector
type PointVectors = rest.PointVectors
type Vector = rest.Vector
type VectorInput = rest.VectorInput
type VectorStruct = rest.VectorStruct
type VectorParams = rest.VectorParams
type SparseVectorParams = rest.SparseVectorParams
type VectorNameConfig = rest.VectorNameConfig
type SnapshotPriority = rest.SnapshotPriority
type PayloadStorageParams = rest.PayloadStorageParams
type CollectionsAliasesResponse = rest.CollectionsAliasesResponse
type UpdateOperation = rest.UpdateOperation
type Query = rest.Query
type Prefetch = rest.Prefetch
type Document = rest.Document
type Image = rest.Image
type InferenceObject = rest.InferenceObject
type StrictModeConfig = rest.StrictModeConfig
type UpdateMode = rest.UpdateMode

type QueryRequest = rest.QueryRequest

type Mmr = rest.Mmr

type ReadConsistency = rest.ReadConsistency
type WriteOrdering = rest.WriteOrdering
type WithLookupInterface = rest.WithLookupInterface

type GroupsResult = rest.GroupsResult
type QueryResponse = rest.QueryResponse

type FacetValue = rest.FacetValue
type FacetResponse = rest.FacetResponse
type SearchMatrixRequest = rest.SearchMatrixRequest
type SearchMatrixOffsetsResponse = rest.SearchMatrixOffsetsResponse
type SearchMatrixPairsResponse = rest.SearchMatrixPairsResponse
type SearchMatrixPair = rest.SearchMatrixPair

type VersionInfo = rest.VersionInfo

type ReplicaState = rest.ReplicaState
type ClusterOperations = rest.ClusterOperations
type ClusterStatus = rest.ClusterStatus
type CollectionClusterInfo = rest.CollectionClusterInfo
type OptimizationsResponse = rest.OptimizationsResponse
type ShardKeysResponse = rest.ShardKeysResponse
type DistributedTelemetryData = rest.DistributedTelemetryData
