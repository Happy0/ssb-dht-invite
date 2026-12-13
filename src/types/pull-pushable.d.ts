declare module 'pull-pushable' {

    export interface PushableStream<T = unknown, E = unknown> {
        (endOrError: Abort, cb: SourceCallback<T>): void;
        push(data: T): void;
    }

    export default function pullPushable<T> (): Pushable<T>;
}