// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveUI.Primitives.Blazor.Components;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Blazor.Tests;

/// <summary>Tests <see cref="ReactiveComponentBase"/> observation, refresh, and disposal against a component attached to an <see cref="HtmlRenderer"/>.</summary>
public sealed class ReactiveComponentBaseTests
{
    /// <summary>The first value pushed to a source.</summary>
    private const int FirstValue = 1;

    /// <summary>The most values a generated script sends.</summary>
    private const int MaxScriptValues = 6;

    /// <summary>How many ways a generated script ends: left open, completed, or failed.</summary>
    private const int EndingKinds = 3;

    /// <summary>How many generated scripts run; each one starts its own renderer.</summary>
    private const int ScriptIterations = 50;

    /// <summary>The debugger reflects disposal without attaching the component to a renderer.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DebuggerDisplay_ReportsCurrentDisposalState()
    {
        HarnessComponent component = new();

        await Assert.That(GetDebuggerDisplay(component)).IsEqualTo("IsDisposed = False");
        component.Dispose();
        await Assert.That(GetDebuggerDisplay(component)).IsEqualTo("IsDisposed = True");
    }

    /// <summary>Verifies an observed value reaches the callback and refreshes the component.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ObservedValueReachesTheCallbackAndRefreshes()
    {
        await using ComponentHarness harness = new();
        var component = await harness.AttachAsync();
        List<int> received = [];
        ManualSource<int> source = new();

        await harness.Dispatcher.InvokeAsync(() =>
        {
            _ = component.ObserveValues(source, received.Add);
            source.Push(FirstValue);
        });

        await Assert.That(received).Contains(FirstValue);
    }

    /// <summary>Verifies a provided error callback receives the source error.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ProvidedErrorCallbackReceivesTheSourceError()
    {
        await using ComponentHarness harness = new();
        var component = await harness.AttachAsync();
        List<Exception> errors = [];
        ManualSource<int> source = new();
        InvalidOperationException failure = new("observed failure");

        await harness.Dispatcher.InvokeAsync(() =>
        {
            _ = component.ObserveSignals(source, static _ => { }, errors.Add, null, refreshAfterCallbacks: true);
            source.Fail(failure);
        });

        await Assert.That(errors).Contains(failure);
    }

    /// <summary>Verifies an error with no callback runs the default observed-error handler, whose throw is contained.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ErrorWithNoCallbackRunsTheDefaultObservedErrorHandler()
    {
        await using ComponentHarness harness = new();
        var component = await harness.AttachAsync();
        ManualSource<int> source = new();
        InvalidOperationException failure = new("unhandled");

        await harness.Dispatcher.InvokeAsync(() =>
        {
            _ = component.ObserveValues(source, static _ => { });
            source.Fail(failure);
        });

        await Assert.That(component.ObservedErrors).Contains(failure);
    }

    /// <summary>Verifies a completion callback runs when the source completes.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CompletionCallbackRunsWhenTheSourceCompletes()
    {
        await using ComponentHarness harness = new();
        var component = await harness.AttachAsync();
        var completed = false;
        ManualSource<int> source = new();

        await harness.Dispatcher.InvokeAsync(() =>
        {
            _ = component.ObserveSignals(source, static _ => { }, null, () => completed = true, refreshAfterCallbacks: true);
            source.Complete();
        });

        await Assert.That(completed).IsTrue();
    }

    /// <summary>Verifies an observation with the refresh suppressed delivers the value to the callback.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ObservationWithoutRefreshStillDeliversTheValue()
    {
        await using ComponentHarness harness = new();
        var component = await harness.AttachAsync();
        List<int> received = [];
        ManualSource<int> source = new();

        await harness.Dispatcher.InvokeAsync(() =>
        {
            _ = component.ObserveSignals(source, received.Add, null, null, refreshAfterCallbacks: false);
            source.Push(FirstValue);
        });

        await Assert.That(received).Contains(FirstValue);
    }

    /// <summary>Verifies invalidation marshals a state change through the renderer.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task InvalidationMarshalsAStateChange()
    {
        await using ComponentHarness harness = new();
        var component = await harness.AttachAsync();

        await harness.Dispatcher.InvokeAsync(() => component.InvalidateComponentAsync());

        await Assert.That(component.IsDisposedState).IsFalse();
    }

    /// <summary>Verifies a second disposal is a no-op.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task SecondDisposalIsANoOp()
    {
        HarnessComponent component = new();

        component.Dispose();
        component.Dispose();

        await Assert.That(component.IsDisposedState).IsTrue();
    }

    /// <summary>Verifies disposal without managed resources leaves the component undisposed.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task DisposalWithoutManagedResourcesLeavesTheComponentUndisposed()
    {
        HarnessComponent component = new();

        component.DisposeWithoutManagedResources();
        await Assert.That(component.IsDisposedState).IsFalse();

        component.Dispose();
        await Assert.That(component.IsDisposedState).IsTrue();
    }

    /// <summary>
    /// For any values, any ending and any disposal point, the component's callbacks see only what the source sent
    /// before the component was disposed, in order, with at most one ending.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CallbacksSeeOnlyNotificationsBeforeDisposalForAnyScript() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, MaxScriptValues], Gen.Int[0, EndingKinds - 1], Gen.Int[0, MaxScriptValues + 1])
            .SampleAsync(CallbacksRespectDisposalAsync, iter: ScriptIterations)).ThrowsNothing();

    /// <summary>Runs one generated script against a fresh component on its own renderer.</summary>
    /// <param name="values">The values the source sends.</param>
    /// <param name="ending">How the source ends: zero leaves it open, one completes it, two fails it.</param>
    /// <param name="disposeAt">How many values are sent before the component is disposed; past the end means never.</param>
    /// <returns>Whether the callbacks saw only what was sent before disposal.</returns>
    private static async Task<bool> CallbacksRespectDisposalAsync(int[] values, int ending, int disposeAt)
    {
        await using ComponentHarness harness = new();
        var component = await harness.AttachAsync();
        ManualSource<int> source = new();
        List<int> received = [];
        var endings = 0;
        return await harness.Dispatcher.InvokeAsync(() =>
        {
            _ = component.ObserveSignals(source, received.Add, _ => endings++, () => endings++, refreshAfterCallbacks: true);
            for (var index = 0; index < values.Length; index++)
            {
                if (index == disposeAt)
                {
                    component.Dispose();
                }

                source.Push(values[index]);
            }

            if (values.Length == disposeAt)
            {
                component.Dispose();
            }

            EndSource(source, ending);
            var sentBeforeDisposal = Math.Min(disposeAt, values.Length);
            var expectedEndings = ending != 0 && disposeAt > values.Length ? 1 : 0;
            return received.SequenceEqual(values.Take(sentBeforeDisposal)) && endings == expectedEndings;
        });
    }

    /// <summary>Ends a manual source: zero leaves it open, one completes it, two fails it.</summary>
    /// <param name="source">The source.</param>
    /// <param name="ending">The ending kind.</param>
    private static void EndSource(ManualSource<int> source, int ending)
    {
        if (ending == 1)
        {
            source.Complete();
        }
        else if (ending == EndingKinds - 1)
        {
            source.Fail(new InvalidOperationException("Fuzzed component failure"));
        }
    }

    /// <summary>Invokes the getter used by the debugger without reflection.</summary>
    /// <param name="component">The component to display.</param>
    /// <returns>The debugger display text.</returns>
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_DebuggerDisplay")]
    private static extern string GetDebuggerDisplay(ReactiveComponentBase component);

    /// <summary>A source whose observer the test drives directly.</summary>
    /// <typeparam name="T">The value type.</typeparam>
    private sealed class ManualSource<T> : IObservable<T>
    {
        /// <summary>The current observer.</summary>
        private IObserver<T>? _observer;

        /// <inheritdoc/>
        public IDisposable Subscribe(IObserver<T> observer)
        {
            _observer = observer;
            return EmptyDisposable.Instance;
        }

        /// <summary>Pushes a value to the observer.</summary>
        /// <param name="value">The value to push.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Push(T value) => _observer?.OnNext(value);

        /// <summary>Fails the observer with an error.</summary>
        /// <param name="error">The error to raise.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Fail(Exception error) => _observer?.OnError(error);

        /// <summary>Completes the observer.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Complete() => _observer?.OnCompleted();
    }

    /// <summary>A reactive component that exposes its protected observation members and reports its own creation.</summary>
    private sealed class HarnessComponent : ReactiveComponentBase
    {
        /// <summary>Gets or sets a callback invoked with this instance once its parameters are set.</summary>
        [Parameter]
        public Action<HarnessComponent>? Captured { get; set; }

        /// <summary>Gets the errors passed to the default observed-error handler.</summary>
        public List<Exception> ObservedErrors { get; } = [];

        /// <summary>Gets a value indicating whether the component is disposed.</summary>
        public bool IsDisposedState => IsDisposed;

        /// <summary>Observes a source with a value callback.</summary>
        /// <typeparam name="T">The value type.</typeparam>
        /// <param name="source">The source sequence.</param>
        /// <param name="onNext">The value callback.</param>
        /// <returns>The tracked subscription.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable ObserveValues<T>(IObservable<T> source, Action<T> onNext) => Observe(source, onNext);

        /// <summary>Observes a source with value, error, and completion callbacks.</summary>
        /// <typeparam name="T">The value type.</typeparam>
        /// <param name="source">The source sequence.</param>
        /// <param name="onNext">The value callback.</param>
        /// <param name="onError">The error callback.</param>
        /// <param name="onCompleted">The completion callback.</param>
        /// <param name="refreshAfterCallbacks">Whether to refresh after callbacks.</param>
        /// <returns>The tracked subscription.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public IDisposable ObserveSignals<T>(
            IObservable<T> source,
            Action<T> onNext,
            Action<Exception>? onError,
            Action? onCompleted,
            bool refreshAfterCallbacks) =>
            Observe(source, onNext, onError, onCompleted, refreshAfterCallbacks);

        /// <summary>Invalidates the component through the renderer.</summary>
        /// <returns>A task that completes when the invalidation is accepted.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Task InvalidateComponentAsync() => InvalidateAsync();

        /// <summary>Runs the disposal path that releases no managed resources.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void DisposeWithoutManagedResources() => Dispose(false);

        /// <inheritdoc/>
        protected override void OnParametersSet() => Captured?.Invoke(this);

        /// <inheritdoc/>
        protected override void OnObservedError(Exception error)
        {
            ObservedErrors.Add(error);
            base.OnObservedError(error);
        }
    }

    /// <summary>Hosts a <see cref="HarnessComponent"/> on an <see cref="HtmlRenderer"/>.</summary>
    private sealed class ComponentHarness : IAsyncDisposable
    {
        /// <summary>The renderer that hosts the component.</summary>
        private readonly HtmlRenderer _renderer = new(EmptyServiceProvider.Instance, NullLoggerFactory.Instance);

        /// <summary>Gets the renderer dispatcher.</summary>
        public Dispatcher Dispatcher => _renderer.Dispatcher;

        /// <summary>Attaches a fresh harness component as a root component.</summary>
        /// <returns>The attached component.</returns>
        public async Task<HarnessComponent> AttachAsync()
        {
            HarnessComponent? captured = null;
            var parameters = ParameterView.FromDictionary(new Dictionary<string, object?> { ["Captured"] = (Action<HarnessComponent>)(component => captured = component), });

            await Dispatcher.InvokeAsync(() => _renderer.BeginRenderingComponent<HarnessComponent>(parameters));

            return captured!;
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ValueTask DisposeAsync() => _renderer.DisposeAsync();
    }

    /// <summary>A service provider that resolves nothing, so the renderer uses its default component activator.</summary>
    private sealed class EmptyServiceProvider : IServiceProvider
    {
        /// <summary>Gets the shared empty provider.</summary>
        public static EmptyServiceProvider Instance { get; } = new();

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public object? GetService(Type serviceType) => null;
    }
}
