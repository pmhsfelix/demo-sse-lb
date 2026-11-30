# Server software organization

Software organization composed by three main parts:
* The `ChatController` implementing the exposed HTTP API.
* The `ChatHub` containing and managing all the active SSE connections.
* The `PostgresChatBackend` implementing the interactions with the Postgres DBMS, including the creation of messages and the listening for notifications.

## The `ChatController` class

Controller class with two main handlers:

* `fun post(@RequestBody body: PostMessageInputModel): ChatMessage`
  * Performs some validation on the input model.
  * Uses the input model to create a `NewMessage` and publishes it in the `ChatBackend`.
  * The `ChatBackend` produces a `ChateMessage`, which is then returned by the handler.

* `fun events(...): SseEmitter`
  * Extracts and validates information from the request.
  * Call `hub.connect`, passing the user identifier and the ID of the last receives message.
  * Returns the `SseEmitter` created by `hub.connect`

## The `PostgresChatBackend` class

Class responsible for the interaction with Postgres.
Exposes the following main methods:
* `publish(message: NewMessage): ChatMessage` 
  * Starts a transaction.
  * Acquires a `pg_advisory_xact_lock`.
  * Inserts a new message in Postgres. A sequential message ID is computed by Postgres on this insertion.
  * Sends a notification.
  * Ends the transaction and returns a `ChatMessage` with a message ID.
  
* `subscribe(afterId: Long, listener: (ChatMessage) -> Unit): ChatBackend.Subscription`
   * Starts a virtual thread, which:
     * Waits for DB notifications.
     * Reads the latest messages from the DB.
     * Sends the message to the provided `listener`.
   * Returns a representation of a subscription.

This class also exposes methods:
  * Read from Postgres the messages after a given ID.
  * Read from Postgres the most recently created messages.

Each subscription creates a virtual thread running the `ListernerLoop` function, which waits for a notification from Postgres and then reads the new messages.
* Keeps a `lastDelivered` to keep track of the last received messages.
* Exposes a `close` method that terminates the thread.

The `PostgresChatBackend` does not store any messages.

## The `ChatHub` class

Any `ChatHub` instance subscribes itself into the provided backend, passing its `onMessage`
as the listener for new messages.

When the backend calls `onMessage` with a new message, this message is delivered to all stored `SseConnection`.

An `SseConnection` contains three things:
* An `SseEmitter`, into which any events should be sent.
* A bounded non-blocking queue to which external parties send outgoing messages.
* A virtual thread is created per `SseConnection` to retrieve outgoing messages from the queue and transform them into events sent to the `SseEmitter`.

The virtual thread in each `SseConnection` decouples the thread from the backend, which calls the `onMessage`, from the writing into the `SseEmitter` instances.
Instead, the backend thread only writes the outgoing message into each `SseConnection` non-blocking queue.
The writing of the outgoing message into the `SseEmitter` is done asynchronously by each `SseConnection` thread. 

The `ChatHub` class exposes a 