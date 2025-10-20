using KafkaEventProcessor.Models;
using System.Collections.Concurrent;

namespace KafkaEventProcessor.Services
{
    public class EventObservable : IObservable<KafkaEvent>
    {
        private readonly ConcurrentDictionary<Guid, IObserver<KafkaEvent>> _observers = new();

        public IDisposable Subscribe(IObserver<KafkaEvent> observer)
        {
            var id = Guid.NewGuid();
            _observers[id] = observer;

            return new Unsubscriber(() => _observers.TryRemove(id, out _));
        }

        public void NotifyObservers(KafkaEvent eventData)
        {
            foreach (var observer in _observers.Values)
            {
                try
                {
                    observer.OnNext(eventData);
                }
                catch (Exception ex)
                {
                    observer.OnError(ex);
                }
            }
        }

        public void Complete()
        {
            foreach (var observer in _observers.Values)
            {
                observer.OnCompleted();
            }
            _observers.Clear();
        }

        private class Unsubscriber : IDisposable
        {
            private readonly Action _unsubscribeAction;
            private bool _disposed = false;

            public Unsubscriber(Action unsubscribeAction)
            {
                _unsubscribeAction = unsubscribeAction;
            }

            public void Dispose()
            {
                if (!_disposed)
                {
                    _unsubscribeAction();
                    _disposed = true;
                }
            }
        }
    }
}