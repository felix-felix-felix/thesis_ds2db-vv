#!/bin/bash

# Function to check the JAR for PlatformName class
check_jar_for_platform_name() {
    local jar_file=$1
    jar tf "$jar_file" | grep -q "org/apache/hadoop/util/PlatformName.class"
}

# Function to download the jar and check for the required class
download_and_check_jar() {
    local version=$1
    local url="https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-common/$version/hadoop-common-$version.jar"
    
    # Download the jar
    echo "Downloading hadoop-common-$version.jar..."
    wget -q "$url" -O hadoop-common-$version.jar
    
    # Check for the PlatformName class
    if check_jar_for_platform_name "hadoop-common-$version.jar"; then
        echo "PlatformName.class found in hadoop-common-$version.jar"
        return 0
    else
        echo "PlatformName.class NOT found in hadoop-common-$version.jar"
        return 1
    fi
}

# Main script
starting_version="3.0.6"  # Start with the latest version
major_version="3.0"       # Major version is fixed to 3.3
minor_version="6"         # Minor version starts at 6

# Try versions starting from the latest and decrement the minor version
while ((minor_version > 0)); do
    version="$major_version.$minor_version"
    
    # Try downloading and checking the current version
    if download_and_check_jar "$version"; then
        # If the class is found, break the loop
        break
    else
        # If not found, delete the jar and try the previous version
        echo "Deleting hadoop-common-$version.jar..."
        rm -f "hadoop-common-$version.jar"
        
        # Decrement the minor version
        ((minor_version--))
    fi
done

if ((minor_version == 0)); then
    echo "Could not find a version with PlatformName.class."
else
    echo "Download completed successfully for version $version."
fi
