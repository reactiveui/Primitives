// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>One step of a generated schedule: how far ahead the work is due, and whether it is cancelled before it runs.</summary>
/// <param name="Delay">How far ahead the work is due, in the scheduler's own units; zero schedules it immediately.</param>
/// <param name="Cancel">Whether the work is cancelled straight after it is scheduled.</param>
internal readonly record struct ScheduleStep(int Delay, bool Cancel);
