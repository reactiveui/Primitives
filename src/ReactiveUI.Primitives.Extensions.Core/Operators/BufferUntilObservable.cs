// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using System.Text;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Extensions.Operators;

/// <summary>Emits strings delimited by startsWith and endsWith, including both delimiters and flushing an unfinished string on completion.</summary>
/// <remarks>A run may hold at most 1,048,576 characters by default; one more ends the sequence with an error.</remarks>
[System.Diagnostics.DebuggerDisplay("BufferUntilObservable: MaxLength = {_maxLength}")]
public sealed class BufferUntilObservable : IObservable<string>
{
    /// <summary>The source observable of characters.</summary>
    private readonly IObservable<char> _source;

    /// <summary>The starting delimiter.</summary>
    private readonly char _startsWith;

    /// <summary>The ending delimiter.</summary>
    private readonly char _endsWith;

    /// <summary>The most characters one run may hold, delimiters included.</summary>
    private readonly int _maxLength;

    /// <summary>Initializes a new instance of the <see cref="BufferUntilObservable"/> class.</summary>
    /// <param name="source">The source observable of characters.</param>
    /// <param name="startsWith">The starting delimiter.</param>
    /// <param name="endsWith">The ending delimiter.</param>
    public BufferUntilObservable(IObservable<char> source, char startsWith, char endsWith)
        : this(source, startsWith, endsWith, PendingLimits.DefaultMaxBufferedCharacters)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="BufferUntilObservable"/> class.</summary>
    /// <param name="source">The source observable of characters.</param>
    /// <param name="startsWith">The starting delimiter.</param>
    /// <param name="endsWith">The ending delimiter.</param>
    /// <param name="maxLength">
    /// The most characters one run may hold, delimiters included, or <see langword="null"/> for no limit. One more
    /// character ends the sequence with an <see cref="InvalidOperationException"/>.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxLength"/> is zero or negative.</exception>
    public BufferUntilObservable(IObservable<char> source, char startsWith, char endsWith, int? maxLength)
    {
        _source = source;
        _startsWith = startsWith;
        _endsWith = endsWith;
        _maxLength = PendingLimits.Resolve(maxLength, nameof(maxLength));
    }

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<string> observer)
    {
        InvalidOperationExceptionHelper.ThrowIfNull(_source);
        ArgumentExceptionHelper.ThrowIfNull(observer);
        BufferUntilWitness witness = new(observer, _startsWith, _endsWith, _maxLength);
        witness.SetSubscription(_source.Subscribe(witness));
        return witness;
    }

    /// <summary>Observer that buffers characters until delimiters are matched.</summary>
    /// <param name="downstream">The downstream observer.</param>
    /// <param name="startsWith">Start char.</param>
    /// <param name="endsWith">End char.</param>
    /// <param name="maxLength">The most characters one run may hold.</param>
    private sealed class BufferUntilWitness(
        IObserver<string> downstream,
        char startsWith,
        char endsWith,
        int maxLength) : IObserver<char>, IDisposable
    {
        /// <summary>Accumulates the characters of the run being buffered.</summary>
        private readonly StringBuilder _sb = new();

        /// <summary>The upstream subscription.</summary>
        private IDisposable? _subscription;

        /// <summary>Set while a run is open, meaning the start delimiter has arrived and the end delimiter has not.</summary>
        private bool _startFound;

        /// <summary>Non-zero once a terminal notification was sent or the subscription was disposed.</summary>
        private int _stopped;

        /// <inheritdoc/>
        public void OnNext(char value)
        {
            if (Volatile.Read(ref _stopped) != 0 || (!_startFound && value != startsWith))
            {
                return;
            }

            if (_sb.Length >= maxLength)
            {
                // The end delimiter has not arrived within the limit, so the run would otherwise grow without bound.
                _ = _sb.Clear();
                OnError(PendingLimits.CharacterOverflow(maxLength));
                return;
            }

            _startFound = true;
            _ = _sb.Append(value);

            if (value != endsWith)
            {
                return;
            }

            downstream.OnNext(_sb.ToString());
            _startFound = false;
            _ = _sb.Clear();
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            if (!TryStop())
            {
                return;
            }

            downstream.OnError(error);
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            if (!TryStop())
            {
                return;
            }

            if (_startFound && _sb.Length > 0)
            {
                downstream.OnNext(_sb.ToString());
            }

            downstream.OnCompleted();
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            _ = Interlocked.Exchange(ref _stopped, 1);
            SinkSubscription.Dispose(ref _subscription);
        }

        /// <summary>Assigns the upstream subscription, disposing it at once when this witness has stopped.</summary>
        /// <param name="subscription">The upstream subscription.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SetSubscription(IDisposable subscription) => SinkSubscription.Set(ref _subscription, subscription);

        /// <summary>Marks the witness stopped and releases the upstream subscription.</summary>
        /// <returns><see langword="true"/> when this call stopped the witness.</returns>
        private bool TryStop()
        {
            if (Interlocked.Exchange(ref _stopped, 1) != 0)
            {
                return false;
            }

            SinkSubscription.Dispose(ref _subscription);
            return true;
        }
    }
}
