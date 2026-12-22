"""Frame extraction utilities for video processing.

This module provides functions to extract frames from videos at specific
timestamps using FFmpeg. Extracted frames are used for perceptual hashing
and thumbnail generation.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import List

from PIL import Image

from haven_cli.media.exceptions import FFmpegError


async def extract_frames(
    video_path: Path,
    timestamps: List[float],
    output_format: str = "RGB",
    width: int = 320,
    height: int = 320,
) -> List[Image.Image]:
    """
    Extract frames at specified timestamps using FFmpeg.

    Args:
        video_path: Path to video file
        timestamps: List of timestamps in seconds
        output_format: PIL image mode (default "RGB")
        width: Target width for extracted frames (default 320)
        height: Target height for extracted frames (default 320)

    Returns:
        List of PIL Image objects in the requested format

    Raises:
        FileNotFoundError: If video file doesn't exist
        FFmpegError: If frame extraction fails

    Example:
        >>> frames = await extract_frames(
        ...     Path("video.mp4"),
        ...     [1.0, 5.0, 10.0]
        ... )
        >>> len(frames)
        3
    """
    if not video_path.exists():
        raise FileNotFoundError(f"Video file not found: {video_path}")

    if not timestamps:
        return []

    # PyAV (declared dependency, av==19.1.0) decodes in-process with a
    # single container — no ffmpeg subprocess per frame, which is what
    # makes this light on RAM. If PyAV cannot open or decode the file,
    # the error propagates: extraction either works or it fails loudly.
    return await asyncio.to_thread(
        _extract_frames_pyav, video_path, timestamps, output_format, width, height
    )


def _extract_frames_pyav(
    video_path: Path,
    timestamps: List[float],
    output_format: str,
    width: int,
    height: int,
) -> List[Image.Image]:
    """Extract frames with PyAV: one container, one decoder, sequential
    seeks in timestamp order. Returns frames in the caller's order."""
    import av

    ordered = sorted(enumerate(timestamps), key=lambda p: p[1])
    by_index: dict[int, Image.Image] = {}
    with av.open(str(video_path)) as container:
        stream = container.streams.video[0]
        stream.thread_type = "AUTO"
        for index, ts in ordered:
            container.seek(int(ts / float(stream.time_base)), stream=stream)
            for frame in container.decode(stream):
                if frame.time is not None and frame.time < ts:
                    continue
                img = frame.to_image().convert(output_format or "RGB")
                img.thumbnail((width, height))
                # Pad to the requested box on black, matching the old
                # ffmpeg scale+pad behaviour callers expect.
                canvas = Image.new(output_format or "RGB", (width, height), "black")
                canvas.paste(img, ((width - img.width) // 2, (height - img.height) // 2))
                by_index[index] = canvas
                break
    return [by_index[i] for i in sorted(by_index)]


async def extract_frames_uniform(
    video_path: Path,
    frame_count: int = 25,
    skip_start_pct: float = 0.05,
    skip_end_pct: float = 0.05,
    **kwargs,
) -> List[Image.Image]:
    """
    Extract frames uniformly distributed across video duration.

    This is useful for creating a visual summary of the video or for
    calculating perceptual hashes.

    Args:
        video_path: Path to video file
        frame_count: Number of frames to extract (default 25)
        skip_start_pct: Percentage of start to skip (default 0.05 = 5%)
        skip_end_pct: Percentage of end to skip (default 0.05 = 5%)
        **kwargs: Additional arguments passed to extract_frames

    Returns:
        List of PIL Image objects

    Example:
        >>> frames = await extract_frames_uniform(Path("video.mp4"), frame_count=8)
        >>> len(frames)
        8
    """
    from haven_cli.media.metadata import extract_video_duration

    duration = await extract_video_duration(video_path)

    if duration <= 0:
        return []

    # Calculate the usable duration (excluding skipped portions)
    skip_start = duration * skip_start_pct
    skip_end = duration * skip_end_pct
    usable_duration = duration - skip_start - skip_end

    if usable_duration <= 0:
        return []

    # Calculate timestamps evenly distributed across usable duration
    if frame_count == 1:
        timestamps = [skip_start + usable_duration / 2]
    else:
        step = usable_duration / frame_count
        timestamps = [skip_start + i * step + step / 2 for i in range(frame_count)]

    return await extract_frames(video_path, timestamps, **kwargs)


def create_sprite_image(
    frames: List[Image.Image],
    columns: int = 5,
    frame_size: int = 160,
) -> Image.Image:
    """
    Create a sprite image (grid) from a list of frames.

    This combines multiple frames into a single image grid, useful for
    perceptual hashing as it captures visual content from across the video.

    Args:
        frames: List of PIL Image objects
        columns: Number of columns in the grid (default 5)
        frame_size: Size of each frame in pixels (default 160)

    Returns:
        PIL Image containing the sprite grid

    Raises:
        ValueError: If frames list is empty

    Example:
        >>> frames = [frame1, frame2, frame3, frame4]
        >>> sprite = create_sprite_image(frames, columns=2, frame_size=160)
        >>> sprite.size
        (320, 320)
    """
    if not frames:
        raise ValueError("Cannot create sprite from empty frame list")

    # Calculate grid dimensions
    frame_count = len(frames)
    columns = min(columns, frame_count)
    rows = (frame_count + columns - 1) // columns  # Ceiling division

    # Create sprite canvas
    sprite = Image.new("RGB", (columns * frame_size, rows * frame_size))

    # Place frames in grid
    for idx, frame in enumerate(frames):
        row = idx // columns
        col = idx % columns

        # Resize frame to uniform size
        resized = frame.resize((frame_size, frame_size), Image.Resampling.LANCZOS)

        # Paste into sprite
        x = col * frame_size
        y = row * frame_size
        sprite.paste(resized, (x, y))

    return sprite
