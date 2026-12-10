def observation_reference(path):
    return {
        "collection": str(path.directory.resolve()),
        "observation": path.observation["id"],
    }
