// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics;

namespace ReactiveUI.Primitives.OccasionallyConnected.ResilienceLab;

/// <summary>Holds final authoritative stream pages received by one client.</summary>
/// <param name="IncrementOnlyCounter">The G-counter stream page.</param>
/// <param name="Counter">The PN-counter stream page.</param>
/// <param name="AddWinsSet">The OR-set stream page.</param>
/// <param name="Lww">The LWW register stream page.</param>
[DebuggerDisplay("IncrementOnlyCounter={IncrementOnlyCounter.Cursor,nq}; Counter={Counter.Cursor,nq}")]
internal sealed record MergeableLoopbackReceivedStates(
    MergeableLoopbackReceivedStream IncrementOnlyCounter,
    MergeableLoopbackReceivedStream Counter,
    MergeableLoopbackReceivedStream AddWinsSet,
    MergeableLoopbackReceivedStream Lww);
