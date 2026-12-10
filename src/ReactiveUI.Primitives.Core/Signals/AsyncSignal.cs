// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Disposables;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Signals;

/// <summary>A signal that records the latest value and replays it to observers when it completes, so the completion can be awaited.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
[System.Diagnostics.DebuggerDisplay("AsyncSignal<{typeof(T).Name,nq}>: IsDisposed = {IsDisposed}")]
public sealed class AsyncSignal<T> : IAwaitSignal<T>
{
    /// <summary>Serializes observer changes and terminal-state transitions.</summary>
    private readonly Lock _observerLock = new();

    /// <summary>The most recent value, replayed when the signal completes.</summary>
    private T? _lastValue;

    /// <summary>Whether a value has been recorded.</summary>
    private bool _hasValue;

    /// <summary>The terminal error, when the signal faulted.</summary>
    private Exception? _lastError;

    /// <summary>The dispatch target: the empty witness or a <see cref="ListWitness{T}"/> fan-out.</summary>
    private IObserver<T> _outObserver = EmptyWitness<T>.Instance;

    /// <summary>Whether this instance is completed.</summary>
    private bool _isCompleted;

    /// <summary>Whether this instance is disposed.</summary>
    private bool _isDisposed;

    /// <summary>Gets a value indicating whether this instance is disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _isDisposed);

    /// <summary>Gets the value the signal completed with.</summary>
    /// <exception cref="InvalidOperationException">The signal has not completed.</exception>
    public T Value
    {
        get
        {
            lock (_observerLock)
            {
                ThrowIfDisposed();
                if (!_isCompleted)
                {
                    throw new InvalidOperationException("AsyncSignal is not completed yet");
                }

                _lastError.Rethrow();

                return _lastValue!;
            }
        }
    }

    /// <summary>Gets a value indicating whether an observer is subscribed and the signal has neither completed nor been disposed.</summary>
    public bool HasObservers => Volatile.Read(ref _outObserver) is not EmptyWitness<T> and not DisposedWitness<T> && !IsCompleted && !IsDisposed;

    /// <summary>Gets a value indicating whether this instance is completed.</summary>
    public bool IsCompleted => Volatile.Read(ref _isCompleted);

    /// <summary>Completes the signal, emitting the recorded value to the current observers first when one was recorded.</summary>
    public void OnCompleted()
    {
        IObserver<T> observers;
        T? completedValue;
        bool hasCompletedValue;
        lock (_observerLock)
        {
            ThrowIfDisposed();
            if (_isCompleted)
            {
                return;
            }

            observers = _outObserver;
            _outObserver = EmptyWitness<T>.Instance;
            Volatile.Write(ref _isCompleted, true);
            completedValue = _lastValue;
            hasCompletedValue = _hasValue;
        }

        if (hasCompletedValue)
        {
            observers.OnNext(completedValue!);
            observers.OnCompleted();
        }
        else
        {
            observers.OnCompleted();
        }
    }

    /// <summary>Registers a callback to run when the signal terminates, on the captured synchronization context.</summary>
    /// <param name="continuation">The callback to run on completion or failure.</param>
    /// <exception cref="ArgumentNullException"><paramref name="continuation"/> is <see langword="null"/>.</exception>
    public void OnCompleted(Action continuation)
    {
        ArgumentExceptionHelper.ThrowIfNull(continuation);

        SubscribeCompletion(continuation, true);
    }

    /// <summary>Faults the signal and forwards <paramref name="error"/> to the current observers, discarding any recorded value.</summary>
    /// <param name="error">The terminal error.</param>
    /// <exception cref="ArgumentNullException"><paramref name="error"/> is <see langword="null"/>.</exception>
    public void OnError(Exception error)
    {
        ArgumentExceptionHelper.ThrowIfNull(error);

        IObserver<T> observers;
        lock (_observerLock)
        {
            ThrowIfDisposed();
            if (_isCompleted)
            {
                return;
            }

            observers = _outObserver;
            _outObserver = EmptyWitness<T>.Instance;
            Volatile.Write(ref _isCompleted, true);
            _lastError = error;
        }

        observers.OnError(error);
    }

    /// <summary>Records <paramref name="value"/> as the value replayed on completion; observers are not notified here.</summary>
    /// <param name="value">The value to record.</param>
    public void OnNext(T value)
    {
        lock (_observerLock)
        {
            ThrowIfDisposed();
            if (_isCompleted)
            {
                return;
            }

            _hasValue = true;
            _lastValue = value;
        }
    }

    /// <summary>Subscribes an observer, delivering the terminal value or error immediately when the signal has completed.</summary>
    /// <param name="observer">The observer to subscribe.</param>
    /// <returns>A handle that removes the observer when disposed.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="observer"/> is <see langword="null"/>.</exception>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        ArgumentExceptionHelper.ThrowIfNull(observer);

        Exception? completionError;
        T? terminalValue;
        bool hasTerminalValue;

        lock (_observerLock)
        {
            ThrowIfDisposed();
            if (!_isCompleted)
            {
                DetachableObserver<AsyncSignal<T>, T> subscription = new(
                    this,
                    observer,
                    static (subject, target) => subject.RemoveObserver(target));
                if (_outObserver is ListWitness<T> listObserver)
                {
                    _outObserver = listObserver.Add(subscription);
                }
                else
                {
                    // Removal collapses the fan-out to the empty witness, never to a lone observer.
                    _outObserver = new ListWitness<T>(new([subscription]));
                }

                return subscription;
            }

            completionError = _lastError;
            terminalValue = _lastValue;
            hasTerminalValue = _hasValue;
        }

        if (completionError is not null)
        {
            observer.OnError(completionError);
        }
        else if (hasTerminalValue)
        {
            observer.OnNext(terminalValue!);
            observer.OnCompleted();
        }
        else
        {
            observer.OnCompleted();
        }

        return EmptyDisposable.Instance;
    }

    /// <summary>Drops the observers and the recorded value, making every later notification throw.</summary>
    public void Dispose()
    {
        if (Volatile.Read(ref _isDisposed))
        {
            return;
        }

        DisposeCore();
    }

    /// <summary>Gets the awaiter for this signal.</summary>
    /// <returns>The signal itself, which acts as its own awaiter.</returns>
    public IAwaitSignal<T> GetAwaiter() => this;

    /// <summary>Gets the completed value, blocking the calling thread until the signal completes or faults.</summary>
    /// <returns>The recorded value, after rethrowing the terminal error when the signal faulted.</returns>
    /// <exception cref="InvalidOperationException">The signal completed without recording a value.</exception>
    public T GetResult()
    {
        WaitIfPending(WaitForCompletion);
        lock (_observerLock)
        {
            _lastError.Rethrow();

            if (!_hasValue)
            {
                throw new InvalidOperationException("The source completed without producing a value.");
            }

            return _lastValue!;
        }
    }

    /// <summary>Removes an observer registered via <see cref="Subscribe"/>; the observer's subscription handle calls this on disposal.</summary>
    /// <param name="observer">The observer to remove.</param>
    public void RemoveObserver(IObserver<T> observer)
    {
        DetachableObserver<AsyncSignal<T>, T>? subscription = null;
        lock (_observerLock)
        {
            if (_outObserver is not ListWitness<T> listObserver)
            {
                _outObserver = EmptyWitness<T>.Instance;
                return;
            }

            // The list holds the subscription wrapper, not the caller's observer, so a caller passing its own
            // observer is matched to the wrapper that forwards to it.
            subscription = observer is DetachableObserver<AsyncSignal<T>, T> ? null : FindSubscription(listObserver, observer);
            if (subscription is null)
            {
                _outObserver = listObserver.Remove(observer);
            }
        }

        // Disposing the wrapper removes it through this method and releases its resource, outside the lock.
        subscription?.Dispose();
    }

    /// <summary>Marks the signal disposed and clears its state under <see cref="_observerLock"/>.</summary>
    internal void DisposeCore()
    {
        lock (_observerLock)
        {
            if (_isDisposed)
            {
                return;
            }

            Volatile.Write(ref _isDisposed, true);
            _outObserver = DisposedWitness<T>.Instance;
            _lastError = null;
            _lastValue = default;
        }
    }

    /// <summary>Invokes the wait operation only while completion is pending.</summary>
    /// <param name="wait">The operation that waits for this signal to complete.</param>
    internal void WaitIfPending(Action<AsyncSignal<T>> wait)
    {
        if (IsCompleted)
        {
            return;
        }

        wait(this);
    }

    /// <summary>Finds the subscription wrapper that forwards to an observer.</summary>
    /// <param name="listObserver">The current observers.</param>
    /// <param name="observer">The caller's observer.</param>
    /// <returns>The wrapper, or <see langword="null"/> when none forwards to <paramref name="observer"/>.</returns>
    private static DetachableObserver<AsyncSignal<T>, T>? FindSubscription(ListWitness<T> listObserver, IObserver<T> observer)
    {
        // Subscribe is the only way into the list, so every entry is a subscription wrapper.
        foreach (var item in listObserver.Observers)
        {
            var subscription = (DetachableObserver<AsyncSignal<T>, T>)item;
            if (subscription.Forwards(observer))
            {
                return subscription;
            }
        }

        return null;
    }

    /// <summary>Blocks the calling thread until the signal completes.</summary>
    /// <param name="signal">The signal supplying the completion notification.</param>
    /// <remarks>
    /// Excluded from coverage: this blocks the calling thread until another thread completes the signal. A test has to
    /// hand off between threads and wait with a time limit, which fails at random on a busy CI machine.
    /// </remarks>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    private static void WaitForCompletion(AsyncSignal<T> signal)
    {
        using ManualResetEvent completionEvent = new(false);
        signal.SubscribeCompletion(() => completionEvent.Set(), false);
        _ = completionEvent.WaitOne();
    }

    /// <summary>Rejects operations after the signal has been disposed.</summary>
    /// <exception cref="ObjectDisposedException">The signal is disposed.</exception>
    private void ThrowIfDisposed()
    {
        if (!IsDisposed)
        {
            return;
        }

        throw new ObjectDisposedException(string.Empty);
    }

    /// <summary>Registers a callback for either terminal notification.</summary>
    /// <param name="continuation">The callback invoked on the terminal notification.</param>
    /// <param name="originalContext">Whether to resume the callback on the captured synchronization context.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SubscribeCompletion(Action continuation, bool originalContext) =>
        Subscribe(new AwaitWitness<T>(continuation, originalContext));
}
