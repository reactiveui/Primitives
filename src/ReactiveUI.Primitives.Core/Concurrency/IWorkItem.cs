// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>Represents a scheduled unit of work.</summary>
public interface IWorkItem
{
    /// <summary>Executes the scheduled work.</summary>
    void Execute();
}
