package org.example.checkpoint;

public class CheckpointException extends RuntimeException {
    public CheckpointException(String msg) { super(msg); }
    public CheckpointException(String msg, Throwable cause) { super(msg, cause); }
}
