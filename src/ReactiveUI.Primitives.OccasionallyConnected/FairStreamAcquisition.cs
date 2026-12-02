// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Identifies an acquired stream head.</summary>
internal sealed class FairStreamAcquisition
{
    /// <summary>Initializes a new instance of the <see cref="FairStreamAcquisition"/> class.</summary>
    /// <param name="streamId">The selected stream identifier.</param>
    internal FairStreamAcquisition(StreamId streamId) => StreamId = streamId;

    /// <summary>Gets the selected stream identifier.</summary>
    internal StreamId StreamId { get; }
}
