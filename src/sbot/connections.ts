

export class Connections {
    stack: any;

    constructor (stack: any) {
        this.stack = stack;
    }

    prepareToReceiveConnection(topic: Uint8Array): Promise<void> {
        throw new Error("wip")
    }

    addConnection(topic: Uint8Array<ArrayBufferLike>): Promise<void> {
        throw new Error("wip")
    }

}